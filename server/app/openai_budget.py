"""
openai_budget.py
~~~~~~~~~~~~~~~~
Estimate of the remaining OpenAI prepaid credit, for the Dashboard Overview card and a daily low-credit push.

OpenAI does not expose the prepaid balance through the API, only what was spent (`GET /v1/organization/costs`, Admin key
with the costs permission). So the estimate works from a balance you read off the billing page, entered on the Dashboard whenever you like (after a
top-up, say) and kept in openai_credit_entries:

    remaining  =  balance  -  (spend since 00:00 UTC that day  -  what had already been spent that day when entered)

Until one has been entered, the pair OPENAI_CREDIT_START / OPENAI_CREDIT_SINCE from .env is used. The costs report lags by hours and may differ a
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
from database.openai_credit.table import CreditRecord, table as credit_table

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


def _calibration() -> CreditRecord | None:
    """The balance in force: the newest one entered, else the .env pair, else None."""
    entry = credit_table.latest()
    if entry:
        return entry
    start, since = settings.openai_credit_start, settings.openai_credit_since
    if start is None or parse_since(since) is None:
        return None
    return CreditRecord(set_at="", kind="set", amount=float(start), balance=float(start),
                        since_day=since.strip(), spent_baseline=0.0)


def _history() -> list[dict]:
    return [{"set_at": e.set_at, "kind": e.kind, "amount": e.amount, "balance": round(e.balance, 2)}
            for e in credit_table.recent(5)]


def _error_label(e: Exception) -> str:
    """A short, key-free description: the status code for HTTP errors, else the exception type."""
    status = getattr(getattr(e, "response", None), "status_code", None)
    return f"HTTP {status}" if status else type(e).__name__


def get_budget(force: bool = False, now: datetime | None = None, get=requests.get) -> dict:
    """The estimate, from cache when younger than 30 minutes. Never raises.

    {"configured": False} when not set up. On an OpenAI error: the last good figures with `stale: true` and `error`,
    or just {"configured": True, "error": ...} when there is nothing cached yet."""
    if not settings.openai_admin_key:
        return {"configured": False}
    now = now or datetime.now(timezone.utc)
    with _lock:
        if not force and _cache["data"] is not None and time.time() - _cache["at"] < CACHE_TTL_S:
            return dict(_cache["data"])
        try:
            cal = _calibration()
            if cal is None:
                return {"configured": False}
            total = fetch_total_spend(settings.openai_admin_key, parse_since(cal.since_day), get=get)
            history = _history()
        except Exception as e:                      # never let the error text (which could echo a key) escape
            label = _error_label(e)
            logger.warning("OpenAI budget fetch failed: %s", label)
            if _cache["data"] is not None:
                return {**_cache["data"], "stale": True, "error": label}
            return {"configured": True, "error": label}
        data = build_budget(max(0.0, total - cal.spent_baseline), cal.balance, cal.since_day,
                            float(settings.openai_credit_low), now)
        data["history"] = history
        _cache.update(at=time.time(), data=data)
        return dict(data)


class BudgetError(Exception):
    """A balance could not be saved; the message is safe to show."""


def save_balance(mode: str, amount: float, now: datetime | None = None, get=requests.get) -> dict:
    """Record a balance read off the billing page ('set') or add a top-up to the one in force ('topup'), then return
    the fresh estimate. A 'set' needs OpenAI to answer, so that today's earlier spend is not subtracted twice."""
    if not settings.openai_admin_key:
        raise BudgetError("The OpenAI Admin key is not set up")
    now = now or datetime.now(timezone.utc)
    with _lock:
        if mode == "set":
            since = now.strftime("%Y-%m-%d")
            try:
                baseline = fetch_total_spend(settings.openai_admin_key, parse_since(since), get=get)
            except Exception as e:
                raise BudgetError(f"OpenAI did not answer ({_error_label(e)}), so nothing was saved") from None
            balance = amount
        else:
            cal = _calibration()
            if cal is None:
                raise BudgetError("Set the balance first")
            since, baseline, balance = cal.since_day, cal.spent_baseline, cal.balance + amount
        credit_table.insert(CreditRecord(set_at=now.strftime("%Y-%m-%dT%H:%M:%SZ"), kind=mode, amount=amount,
                                         balance=balance, since_day=since, spent_baseline=baseline))
        _cache.update(at=0.0, data=None)
    return get_budget(force=True, now=now, get=get)


def reset_cache() -> None:
    with _lock:
        _cache.update(at=0.0, data=None)
