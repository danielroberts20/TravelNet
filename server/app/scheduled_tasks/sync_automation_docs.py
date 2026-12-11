"""
Propose the Automation docs (Shortcuts, Scriptable widgets, Prefect flows) as a pull request to the docs repository.
Scheduled: nightly at 05:10 trip time, after index-docs-for-trevor (04:50), so the docs checkout is fresh.

AUTOMATION_DOCS_PR chooses what happens: off, shadow (the default: build, check and log what would change) or live
(commit to auto/automation-sync and open or update a pull request). A person always merges. Logic and safeguards:
automation/docs_sync.py. Plan: plans/SHORTCUT_DOCS.md (docs).
"""

from __future__ import annotations

import pathlib

from prefect import flow, get_run_logger
from config.editable import load_overrides

load_overrides()

import config.general as cfg
from automation.docs_sync import sync
from automation.store import AUTOMATION_DIR
from config.settings import settings
from notifications import log_on_success, notify_on_completion, record_flow_result, send_notification

APP_ROOT = pathlib.Path(__file__).resolve().parents[1]


@flow(name="sync-automation-docs", on_failure=[notify_on_completion], on_crashed=[notify_on_completion],
      on_completion=[log_on_success])
def sync_automation_docs_flow() -> dict:
    log = get_run_logger()
    result = sync(str(cfg.AUTOMATION_DOCS_PR), pathlib.Path(str(cfg.DOCS_SOURCE_DIR)), APP_ROOT, AUTOMATION_DIR,
                  settings.docs_repo, settings.docs_repo_token)
    log.info("Automation docs: %s", result)
    if result.get("status") == "pr_opened":
        send_notification("Automation docs", f"A docs pull request is ready to review ({result['changed']} files).",
                          time_sensitive=False)
    record_flow_result(result)
    return result
