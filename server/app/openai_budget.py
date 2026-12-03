"""
openai_budget.py
~~~~~~~~~~~~~~~~
Estimate of the remaining OpenAI prepaid credit, for the Dashboard Overview card and a daily low-credit push.

OpenAI does not expose the prepaid balance through the API, only what was spent (`GET /v1/organization/costs`, Admin key
with the costs permission). So the estimate is a calibration pair you set once and re-set when you like:

    remaining  =  OPENAI_CREDIT_START  -  spend since OPENAI_CREDIT_SINCE

where START is the balance the OpenAI billing page showed on SINCE. The costs report lags by hours and may differ a
little from the billed amount, so treat it as an estimate and re-calibrate occasionally.

Safety: the Admin key is only ever sent to api.openai.com, never logged and never returned; errors are reduced to a
type name or status code. Results are cached for 30 minutes so a Dashboard refresh cannot hammer the API.
"""
import logging
import threading
import time
from datetime import datetime, timezone

import requests

from config.settings import settings

logger = logging.getLogger(__name__)

COSTS_URL = "https://api.openai.com/v1/organization/costs"
PAGE_LIMIT = 180          # the API maximum; always sent explicitly (a missing limit has been seen to break paging)
MAX_PAGES = 20            # a page is up to 180 daily buckets: far more than any credit lifetime
TIMEOUT_S = 15
CACHE_TTL_S = 1800

_lock = threading.Lock()
_cache: dict = {"at": 0.0, "data": None}


def parse_since(since: str | None) -> int | None:
    """Epoch seconds of 00:00 UTC on `since` (YYYY-MM-DD), or None if unset or not a valid date."""
    if not since:
        return None
    try:
        return int(datetime.strptime(since.strip(), "%Y-%m-%d").replace(tzinfo=timezone.utc).timestamp())
    except ValueError:
        return None


def fetch_total_spend(admin_key: str, start_time: int, get=requests.get) -> float:
    """Sum of every cost line from `start_time` to now, following the pagination cursor. Raises on HTTP errors."""
    total, page = 0.0, None
    for _ in range(MAX_PAGES):
        params = {"start_time": start_time, "bucket_width": "1d", "limit": PAGE_LIMIT}
        if page:
            params["page"] = page
        resp = get(COSTS_URL, headers={"Authorization": f"Bearer {admin_key}"}, params=params, timeout=TIMEOUT_S)
        resp.raise_for_status()
        body = resp.json()
        for bucket in body.get("data", []):
            for result in bucket.get("results", []):
                amount = result.get("amount") or {}
                if str(amount.get("currency", "usd")).lower() == "usd":
                    total += float(amount.get("value") or 0.0)
        page = body.get("next_page")
        if not body.get("has_more") or not page:
            return total
    logger.warning("OpenAI costs: stopped after %d pages", MAX_PAGES)
    return total


def build_budget(spent: float, starting: float, since: str, low: float, now: datetime) -> dict:
    remaining = starting - spent
    return {
        "configured": True, "currency": "usd", "starting": round(starting, 4), "spent": round(spent, 4),
        "remaining": round(remaining, 4), "since": since, "low_threshold": low, "low": remaining < low,
        "as_of": now.strftime("%Y-%m-%dT%H:%M:%SZ"), "stale": False,
    }


def _configured():
    key, start = settings.openai_admin_key, settings.openai_credit_start
    since = settings.openai_credit_since
    return bool(key) and start is not None and parse_since(since) is not None


def _error_label(e: Exception) -> str:
    """A short, key-free description: the status code for HTTP errors, else the exception type."""
    status = getattr(getattr(e, "response", None), "status_code", None)
    return f"HTTP {status}" if status else type(e).__name__


def get_budget(force: bool = False, now: datetime | None = None, get=requests.get) -> dict:
    """The estimate, from cache when younger than 30 minutes. Never raises.

    {"configured": False} when not set up. On an OpenAI error: the last good figures with `stale: true` and `error`,
    or just {"configured": True, "error": ...} when there is nothing cached yet."""
    if not _configured():
        return {"configured": False}
    now = now or datetime.now(timezone.utc)
    with _lock:
        if not force and _cache["data"] is not None and time.time() - _cache["at"] < CACHE_TTL_S:
            return dict(_cache["data"])
        try:
            spent = fetch_total_spend(settings.openai_admin_key, parse_since(settings.openai_credit_since), get=get)
        except Exception as e:                      # never let the error text (which could echo a key) escape
            label = _error_label(e)
            logger.warning("OpenAI budget fetch failed: %s", label)
            if _cache["data"] is not None:
                return {**_cache["data"], "stale": True, "error": label}
            return {"configured": True, "error": label}
        data = build_budget(spent, float(settings.openai_credit_start), settings.openai_credit_since.strip(),
                            float(settings.openai_credit_low), now)
        _cache.update(at=time.time(), data=data)
        return dict(data)


def reset_cache() -> None:
    with _lock:
        _cache.update(at=0.0, data=None)
