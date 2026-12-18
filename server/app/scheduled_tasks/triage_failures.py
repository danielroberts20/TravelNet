"""
Failure triage. Scheduled: every 30 minutes.

Finds flow runs that failed or crashed in the last 24 hours (a few per run, never this flow itself) and asks Trevor for a
short note: what failed, one-off or repeating, one thing to check. The error text is scrubbed of anything that looks like a
credential before it leaves the Pi. Trevor stores the note; nothing is changed or restarted, and the push alerts are
unchanged. The Overview shows recent notes. Toggle off means no Prefect query and no model call.
"""
import logging
from datetime import datetime, timedelta, timezone

import requests
from prefect import flow, get_run_logger

from notifications import log_on_success, notify_on_completion
from scheduled_tasks.check_flow_freshness import _api
from scheduled_tasks.job_logging import logger_or_fallback
from scheduled_tasks.trevor_client import feature_on, post_explain, scrub

logger = logging.getLogger(__name__)

MAX_PER_RUN = 3
SELF = "triage-failures"
TIMEOUT = 15


def _post(path: str, body: dict):
    url, auth = _api()
    r = requests.post(f"{url}{path}", json=body, auth=auth, timeout=TIMEOUT)
    r.raise_for_status()
    return r.json()


def failed_runs(now: datetime) -> list[dict]:
    since = (now - timedelta(hours=24)).strftime("%Y-%m-%dT%H:%M:%SZ")
    return _post("/flow_runs/filter", {"limit": 20, "sort": "START_TIME_DESC", "flow_runs": {
        "state": {"type": {"any_": ["FAILED", "CRASHED"]}}, "start_time": {"after_": since}}})


def recent_runs_body(flow_id: str) -> dict:
    """Prefect rejects a flow_id inside flow_runs (extra_forbidden); the flow filter is a top-level key."""
    return {"limit": 8, "sort": "START_TIME_DESC", "flows": {"id": {"any_": [flow_id]}},
            "flow_runs": {"state": {"type": {"not_any_": ["SCHEDULED"]}}}}


def build_facts(run: dict, flow_name: str, recent: list[dict]) -> dict:
    state = run.get("state") or {}
    return {"flow": flow_name, "state": state.get("name") or state.get("type"), "started": run.get("start_time"),
            "error": scrub(state.get("message") or ""),
            "recent_runs": [{"state": (r.get("state") or {}).get("name"), "started": r.get("start_time")} for r in recent]}


def run_triage(now: datetime | None = None, post=post_explain) -> dict:
    if not feature_on("triage"):
        return {"status": "skipped", "reason": "the master switch or the triage toggle is off"}
    now = now or datetime.now(timezone.utc)
    done = seen = 0
    for run in failed_runs(now):
        if done >= MAX_PER_RUN:
            break
        flow_name = _post("/flows/filter", {"flows": {"id": {"any_": [run["flow_id"]]}}, "limit": 1})
        flow_name = flow_name[0]["name"] if flow_name else run.get("name", "unknown")
        if flow_name == SELF:
            continue
        seen += 1
        recent = _post("/flow_runs/filter", recent_runs_body(run["flow_id"]))
        out = post("triage", f"run:{run['id']}", build_facts(run, flow_name, recent))
        done += out.get("status") == "ok"          # cached runs are free and don't count against the cap on new calls
    return {"status": "ok", "failed_seen": seen, "new_notes": done}


@flow(name=SELF, on_failure=[notify_on_completion], on_crashed=[notify_on_completion], on_completion=[log_on_success])
def triage_failures_flow():
    result = run_triage()
    logger_or_fallback(get_run_logger, __name__).info("triage: %s", result)
    return result


if __name__ == "__main__":
    triage_failures_flow()
