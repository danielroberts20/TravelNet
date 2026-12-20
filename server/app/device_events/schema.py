"""
device_events/schema.py
~~~~~~~~~~~~~~~~~~~~~~~
Validation for POST /v1/device-events. Pure functions: no database, no web framework.

The batch is `{"schemaVersion": 1, "sentAt": <optional>, "items": [...]}` and each item is
`{"type": "battery"|"heartbeat", "id": <uuid>, "createdAt": <time>, "payload": {...}}` (the payload may repeat `id`;
if it does it must match). An item may also carry `source` (what woke the app: foreground, background, manual or
watch-relay) next to `type`; absent or null means unknown. Any other extra field anywhere is ignored, so the app can add
fields (attemptCount, lastError) without an immediate server change.

One bad item must not sink the batch, so an item that fails validation is *rejected* with a stable reason code and the
rest are stored. A rejection is permanent: the app should drop that item and never resend it. Problems with the batch
as a whole are a BatchError (an HTTP error); they are transient or fixable by the app.

Rejection reasons:  invalid_item, unknown_type, invalid_id, id_mismatch, missing_field, invalid_field.
"""
from __future__ import annotations

import math
import re
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

from database.device_events.table import BatteryRecord, HeartbeatRecord

SUPPORTED_SCHEMA_VERSIONS = (1,)
DEVICE_KINDS = ("phone", "watch")
CHARGING_STATES = ("unplugged", "charging", "full", "unknown")
# What woke the app when it took the item. Optional, sent next to `type` (not inside `payload`).
ITEM_SOURCES = ("foreground", "background", "manual", "watch-relay")
PERMISSION_STATUSES = ("granted", "denied", "notDetermined")

_UUID_RE = re.compile(r"^[0-9A-Fa-f]{8}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{12}$")
_CONTROL_RE = re.compile(r"[\x00-\x1f\x7f]")
_MIN_YEAR, _MAX_YEAR = 2000, 2100    # a Swift distantPast / distantFuture or an epoch-zero date is garbage, not a time


class BatchError(Exception):
    """The whole request is refused. `status` is the HTTP status; `code` a stable machine-readable name."""

    def __init__(self, status: int, code: str, detail: str, **extra: Any):
        super().__init__(detail)
        self.status, self.code, self.detail, self.extra = status, code, detail, extra


class Rejection(Exception):
    """One item is refused."""

    def __init__(self, reason: str, detail: str, field: Optional[str] = None):
        super().__init__(detail)
        self.reason, self.detail, self.field = reason, detail, field


@dataclass
class ParsedItem:
    index: int
    raw_id: str                 # as the app sent it (echoed back in the response)
    kind: str                   # 'battery' | 'heartbeat'
    record: Any                 # BatteryRecord | HeartbeatRecord
    event_time: datetime        # recordedAt / sentAt


def fmt_utc(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_time(value: Any, field: str) -> datetime:
    """An ISO 8601 time with an explicit zone, as UTC. A time with no zone is refused: it would be a guess."""
    if not isinstance(value, str) or not value.strip():
        raise Rejection("invalid_field", "must be an ISO 8601 date-time string", field)
    try:
        dt = datetime.fromisoformat(value.strip().replace("Z", "+00:00").replace("z", "+00:00"))
    except ValueError:
        raise Rejection("invalid_field", "not a valid ISO 8601 date-time", field)
    if dt.tzinfo is None:
        raise Rejection("invalid_field", "must include a time zone (use UTC, e.g. 2026-12-19T04:44:36Z)", field)
    dt = dt.astimezone(timezone.utc)
    if not (_MIN_YEAR <= dt.year <= _MAX_YEAR):
        raise Rejection("invalid_field", f"year must be between {_MIN_YEAR} and {_MAX_YEAR}", field)
    return dt


def _require(d: dict, key: str) -> Any:
    if key not in d or d[key] is None:
        raise Rejection("missing_field", "required", key)
    return d[key]


def _string(d: dict, key: str, *, required: bool, max_len: int) -> Optional[str]:
    v = _require(d, key) if required else d.get(key)
    if v is None:
        return None
    if not isinstance(v, str) or not v.strip() or len(v) > max_len or _CONTROL_RE.search(v):
        raise Rejection("invalid_field", f"must be a non-empty string of at most {max_len} characters", key)
    return v


def _enum(d: dict, key: str, allowed: tuple) -> str:
    v = _require(d, key)
    if not isinstance(v, str) or v not in allowed:
        raise Rejection("invalid_field", f"must be one of {', '.join(allowed)}", key)
    return v


def _bool(d: dict, key: str, *, required: bool) -> Optional[bool]:
    v = _require(d, key) if required else d.get(key)
    if v is None:
        return None
    if not isinstance(v, bool):
        raise Rejection("invalid_field", "must be true or false", key)
    return v


def _level(d: dict) -> float:
    v = _require(d, "level")
    if isinstance(v, bool) or not isinstance(v, (int, float)) or not math.isfinite(v) or not (0 <= v <= 1):
        raise Rejection("invalid_field", "must be a number from 0 to 1", "level")
    return float(v)


def parse_uuid(value: Any) -> str:
    """The canonical lower-case form of a UUID given in the usual 8-4-4-4-12 form."""
    if not isinstance(value, str) or not _UUID_RE.match(value):
        raise Rejection("invalid_id", "must be a UUID like 123e4567-e89b-12d3-a456-426614174000", "id")
    return str(uuid.UUID(value))


def _skew(event_time: datetime, received: datetime, batch_skew: Optional[float], tolerance_s: float) -> tuple[bool, Optional[float]]:
    """(flag, skew_seconds). The reliable measure is the batch's own sentAt against our clock; without it, an event
    dated in the future is the only sign we can see (a late-delivered old event is normal)."""
    if batch_skew is not None:
        return abs(batch_skew) > tolerance_s, batch_skew
    return (event_time - received).total_seconds() > tolerance_s, None


def parse_item(index: int, raw: Any, *, received: datetime, token_id: Optional[str],
               batch_skew: Optional[float], skew_tolerance_s: float) -> ParsedItem:
    """Validate one item and build its record, or raise Rejection."""
    if not isinstance(raw, dict):
        raise Rejection("invalid_item", "each item must be a JSON object")
    kind = raw.get("type")
    if kind not in ("battery", "heartbeat"):
        raise Rejection("unknown_type", "type must be 'battery' or 'heartbeat'", "type")
    item_id = parse_uuid(raw.get("id"))
    payload = raw.get("payload")
    if not isinstance(payload, dict):
        raise Rejection("missing_field", "payload must be an object", "payload")
    if payload.get("id") is not None and parse_uuid(payload["id"]) != item_id:
        raise Rejection("id_mismatch", "payload.id must equal the item id", "payload.id")
    source = raw.get("source")
    if source is not None and (not isinstance(source, str) or source not in ITEM_SOURCES):
        raise Rejection("invalid_field", f"source must be one of: {', '.join(ITEM_SOURCES)}", "source")
    created_at = fmt_utc(parse_time(raw.get("createdAt"), "createdAt"))
    received_s = fmt_utc(received)
    try:
        if kind == "battery":
            recorded = parse_time(_require(payload, "recordedAt"), "recordedAt")
            flag, skew = _skew(recorded, received, batch_skew, skew_tolerance_s)
            record: Any = BatteryRecord(
                id=item_id,
                device_id=_string(payload, "deviceID", required=True, max_len=128),
                user_id=_string(payload, "userID", required=False, max_len=128),
                device_kind=_enum(payload, "deviceKind", DEVICE_KINDS),
                level=_level(payload),
                charging_state=_enum(payload, "chargingState", CHARGING_STATES),
                is_low_power_mode=_bool(payload, "isLowPowerMode", required=False),
                recorded_at=fmt_utc(recorded), created_at=created_at, received_at=received_s,
                token_id=token_id, clock_skew=flag, skew_seconds=skew, source=source)
            event_time = recorded
        else:
            sent = parse_time(_require(payload, "sentAt"), "sentAt")
            flag, skew = _skew(sent, received, batch_skew, skew_tolerance_s)
            last_sync = payload.get("lastSyncAt")
            record = HeartbeatRecord(
                id=item_id,
                device_id=_string(payload, "deviceID", required=True, max_len=128),
                user_id=_string(payload, "userID", required=False, max_len=128),
                sent_at=fmt_utc(sent),
                last_sync_at=None if last_sync is None else fmt_utc(parse_time(last_sync, "lastSyncAt")),
                permission_status=_enum(payload, "permissionStatus", PERMISSION_STATUSES),
                is_watch_linked=_bool(payload, "isWatchLinked", required=True),
                app_version=_string(payload, "appVersion", required=True, max_len=64),
                created_at=created_at, received_at=received_s,
                token_id=token_id, clock_skew=flag, skew_seconds=skew, source=source)
            event_time = sent
    except Rejection as r:
        if r.field and not r.field.startswith("payload"):
            r.field = r.field if r.field in ("type", "id", "createdAt", "payload", "source") else f"payload.{r.field}"
        raise
    return ParsedItem(index=index, raw_id=raw["id"], kind=kind, record=record, event_time=event_time)


def parse_batch_header(obj: Any, *, max_items: int) -> tuple[list, Optional[datetime]]:
    """Check the batch envelope. Returns (items, sentAt or None). Raises BatchError."""
    if not isinstance(obj, dict):
        raise BatchError(400, "invalid_batch", "the body must be a JSON object with schemaVersion and items")
    version = obj.get("schemaVersion")
    if version is None:
        raise BatchError(400, "missing_schema_version", "schemaVersion is required", supported=list(SUPPORTED_SCHEMA_VERSIONS))
    if isinstance(version, bool) or version not in SUPPORTED_SCHEMA_VERSIONS:
        raise BatchError(400, "unsupported_schema_version", f"schemaVersion {version!r} is not supported",
                         supported=list(SUPPORTED_SCHEMA_VERSIONS))
    items = obj.get("items")
    if not isinstance(items, list):
        raise BatchError(400, "invalid_batch", "items must be an array")
    if len(items) > max_items:
        raise BatchError(413, "too_many_items", f"a batch holds at most {max_items} items; split it", maxItems=max_items)
    sent_at = None
    if obj.get("sentAt") is not None:
        try:
            sent_at = parse_time(obj["sentAt"], "sentAt")
        except Rejection:
            raise BatchError(400, "invalid_batch", "sentAt must be an ISO 8601 date-time with a time zone")
    return items, sent_at
