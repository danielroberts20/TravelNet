"""
scheduled_tasks/build_public_explorer.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Daily at 09:50 trip time (after compute-feature-correlations at 09:40). Builds the public website's Explorer file
(public/explorer.py: weekly aggregates, countries only, no amounts), validates it, and writes it to
DATA_DIR/public_explorer.json. When PUBLIC_EXPLORER_PUSH is on it also commits it to docs/public_explorer.json in the
public repo (served by GitHub Pages). A file that fails validation is never written or pushed: the flow raises, so the
failure hook sends a push.
"""
from __future__ import annotations

import json
from datetime import datetime, timezone

from prefect import flow, get_run_logger

from config.editable import load_overrides
load_overrides()

from config.general import DATA_DIR, PUBLIC_EXPLORER_PUSH
from database.connection import get_conn
from notifications import log_on_success, notify_on_completion, record_flow_result
from public.explorer import build_public_explorer, validate_public_explorer
from public.stats import _load_travel_yml

REPO_PATH = "docs/public_explorer.json"
LOCAL_NAME = "public_explorer.json"


def run_public_explorer(conn, today, travel: dict, push: bool, out_dir=DATA_DIR, publish=None) -> dict:
    """The whole job (the flow and the tests call this). Returns a short summary; raises on a failed check."""
    doc = build_public_explorer(conn, today, travel)
    problems = validate_public_explorer(doc, today)
    if problems:
        raise ValueError("public Explorer file failed validation: " + "; ".join(problems[:10]))
    out = out_dir / LOCAL_NAME
    out.write_text(json.dumps(doc, indent=2, ensure_ascii=False))
    summary = {"weeks": len(doc["weeks"]), "through_week": doc["through_week"], "countries": len(doc["countries"]),
               "correlations": len(doc["correlations"]), "bytes": out.stat().st_size,
               "pushed": False, "mode": "live" if push else "shadow"}
    if push:
        if publish is None:
            from public.github_publish import publish_json as publish
        summary["result"] = publish(REPO_PATH, doc, "public explorer")
        summary["pushed"] = True
    return summary


@flow(name="build-public-explorer", on_failure=[notify_on_completion], on_crashed=[notify_on_completion],
      on_completion=[log_on_success])
def build_public_explorer_flow() -> dict:
    logger = get_run_logger()
    today = datetime.now(timezone.utc).date()
    conn = get_conn(read_only=True)
    try:
        summary = run_public_explorer(conn, today, _load_travel_yml(), bool(PUBLIC_EXPLORER_PUSH))
    finally:
        conn.close()
    logger.info(f"Public Explorer file: {summary}")
    record_flow_result(summary)
    return summary


if __name__ == "__main__":
    build_public_explorer_flow()
