"""
Daily check that every scheduled flow has actually SUCCEEDED recently.
Scheduled: 09:30 daily.

A hook cannot report a run whose process was killed outright (for example an out-of-memory kill), and a worker that
missed its schedule sends nothing at all. So instead of waiting for bad news, ask Prefect when each scheduled
deployment last completed and compare that with how often it should run:

    stale  =  no COMPLETED run within max(3 x its longest normal gap, 2 hours)

Manual-only deployments (no schedule) and paused schedules are skipped. One push lists everything stale. If Prefect
itself cannot be reached the flow fails, which sends the usual failure notification.
"""
import logging
import os
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import requests
from cronsim import CronSim
from prefect import flow, get_run_logger

from notifications import error_notification, log_on_success, notify_on_completion

logger = logging.getLogger(__name__)

STALE_FACTOR = 3
MIN_STALE = timedelta(hours=2)
GAPS_LOOKED_AT = 6            # irregular crons (e.g. 2nd, 9th, 16th, 23rd) have uneven gaps: use the longest
MAX_LINES_IN_ALERT = 10
API_TIMEOUT_S = 15


def expected_period(cron: str, tz_name: str | None, now: datetime) -> timedelta:
    """The longest gap between the next few fire times of `cron` (in `tz_name`)."""
    tz = ZoneInfo(tz_name) if tz_name else timezone.utc
    it = CronSim(cron, now.astimezone(tz))
    fires = [next(it) for _ in range(GAPS_LOOKED_AT + 1)]
    return max(b - a for a, b in zip(fires, fires[1:]))


def deployment_period(dep: dict, now: datetime) -> timedelta | None:
    """The shortest period over a deployment's active cron schedules, or None if it has none (manual / paused)."""
    if dep.get("paused"):
        return None
    periods = []
    for sch in dep.get("schedules") or []:
        spec = sch.get("schedule") or {}
        if sch.get("active") and spec.get("cron"):
            try:
                periods.append(expected_period(spec["cron"], spec.get("timezone"), now))
            except Exception as e:                      # an unparseable cron must not hide every other deployment
                logger.warning("Could not read the schedule of %s: %s", dep.get("name"), type(e).__name__)
    return min(periods) if periods else None


def _parse(ts: str | None) -> datetime | None:
    return datetime.fromisoformat(ts.replace("Z", "+00:00")) if ts else None


def find_stale(deployments: list[dict], last_success: dict[str, datetime | None], now: datetime,
               history_start: datetime | None = None) -> list[dict]:
    """[{name, age, period}] for deployments with no recent COMPLETED run. `age` is None if no success is on record.

    Prefect keeps only a short run history (about two weeks here), so "no success on record" proves nothing about a
    monthly flow. A deployment with no success is flagged only when the visible history (and its own age) already
    covers more than its limit.
    """
    stale = []
    for dep in deployments:
        period = deployment_period(dep, now)
        if period is None:
            continue
        limit = max(STALE_FACTOR * period, MIN_STALE)
        last = last_success.get(dep["id"])
        if last is not None:
            age = now - last
            if age > limit:
                stale.append({"name": dep["name"], "age": age, "period": period})
        else:
            created = _parse(dep.get("created"))
            observed_since = max([t for t in (created, history_start) if t is not None], default=None)
            if observed_since is not None and now - observed_since > limit:
                stale.append({"name": dep["name"], "age": None, "period": period})
    return sorted(stale, key=lambda s: s["name"])


def find_stale_ticker(state: dict, schedules: dict, now: datetime) -> list[dict]:
    """Same rule for the jobs the worker's ticker runs (ticker.py), from its state file instead of Prefect runs.

    No state file at all (first start after a deploy) proves nothing, so it is skipped. A job missing from a state
    file that exists has never succeeded since the ticker began.
    """
    if not state:
        return []
    stale = []
    for name, (cron, _desc) in schedules.items():
        period = expected_period(cron, None, now)
        limit = max(STALE_FACTOR * period, MIN_STALE)
        last = _parse((state.get(name) or {}).get("last_success"))
        if last is None or now - last > limit:
            stale.append({"name": name, "age": None if last is None else now - last, "period": period})
    return sorted(stale, key=lambda s: s["name"])


def _human(delta: timedelta) -> str:
    hours = delta.total_seconds() / 3600
    return f"{hours:.0f}h" if hours < 48 else f"{hours / 24:.0f}d"


def format_alert(stale: list[dict]) -> str:
    lines = []
    for s in stale[:MAX_LINES_IN_ALERT]:
        last = "never succeeded" if s["age"] is None else f"last success {_human(s['age'])} ago"
        lines.append(f"{s['name']}: {last} (runs about every {_human(s['period'])})")
    if len(stale) > MAX_LINES_IN_ALERT:
        lines.append(f"…and {len(stale) - MAX_LINES_IN_ALERT} more")
    return f"⚠️ {len(stale)} flow(s) have not succeeded recently:\n" + "\n".join(lines)


# --- Prefect API (plain HTTP, the same calls the Dashboard and the Watchdog already make) ---

def _api() -> tuple[str, tuple[str, str] | None]:
    url = os.environ["PREFECT_API_URL"].rstrip("/")
    auth = os.environ.get("PREFECT_API_AUTH_STRING", "")
    return url, tuple(auth.split(":", 1)) if ":" in auth else None


def fetch_deployments() -> list[dict]:
    url, auth = _api()
    resp = requests.post(f"{url}/deployments/filter", json={"limit": 200}, auth=auth, timeout=API_TIMEOUT_S)
    resp.raise_for_status()
    return resp.json()


def fetch_last_success(deployment_id: str) -> datetime | None:
    url, auth = _api()
    resp = requests.post(
        f"{url}/flow_runs/filter",
        json={
            "limit": 1, "sort": "END_TIME_DESC",
            "deployments": {"id": {"any_": [deployment_id]}},
            "flow_runs": {"state": {"type": {"any_": ["COMPLETED"]}}},
        },
        auth=auth, timeout=API_TIMEOUT_S,
    )
    resp.raise_for_status()
    runs = resp.json()
    return _parse(runs[0].get("end_time")) if runs else None


def fetch_history_start() -> datetime | None:
    """When Prefect's run history starts: the oldest finished run it still holds."""
    url, auth = _api()
    resp = requests.post(
        f"{url}/flow_runs/filter",
        json={"limit": 1, "sort": "START_TIME_ASC",
              "flow_runs": {"state": {"type": {"any_": ["COMPLETED", "FAILED", "CRASHED"]}}}},
        auth=auth, timeout=API_TIMEOUT_S,
    )
    resp.raise_for_status()
    runs = resp.json()
    return _parse(runs[0].get("start_time")) if runs else None


@flow(name="check-flow-freshness", on_failure=[notify_on_completion], on_crashed=[notify_on_completion],
      on_completion=[log_on_success])
def check_flow_freshness_flow():
    log = get_run_logger()
    now = datetime.now(timezone.utc)
    deployments = fetch_deployments()
    scheduled = [d for d in deployments if deployment_period(d, now) is not None]
    last_success = {d["id"]: fetch_last_success(d["id"]) for d in scheduled}
    stale = find_stale(deployments, last_success, now, fetch_history_start())
    from config.schedules import TICKER_SCHEDULES
    from ticker import read_state
    stale = sorted(stale + find_stale_ticker(read_state(), TICKER_SCHEDULES, now), key=lambda s: s["name"])
    if stale:
        log.warning("%d stale flow(s): %s", len(stale), ", ".join(s["name"] for s in stale))
        error_notification(format_alert(stale))
    else:
        log.info("All %d scheduled flows have succeeded recently", len(scheduled))
    return {"scheduled": len(scheduled), "stale": [s["name"] for s in stale]}


if __name__ == "__main__":
    check_flow_freshness_flow()
