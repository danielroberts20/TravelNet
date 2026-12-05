"""
Index the public documentation for Trevor's search_docs.
Scheduled: nightly at 04:50 trip time, after the journal (04:30) and photo (04:40) reconciles. A host cron line keeps
the docs checkout current (git pull on main) before it runs; the checkout is mounted read-only at DOCS_SOURCE_DIR.

Builds the PUBLIC edition with the docs repository's own tools, runs the public leak scan (any hit stops the run and
nothing is sent), splits the pages at H2/H3 headings and pushes the complete set to Trevor (POST /ingest/docs,
reconcile). Unchanged sections are not re-embedded. Plan: plans/SEARCH_DOCS.md (docs).
"""

from __future__ import annotations

import pathlib

from prefect import flow, get_run_logger
from config.editable import load_overrides

load_overrides()

import config.general as cfg
from docs_index.build import build_and_push
from notifications import log_on_success, notify_on_completion, record_flow_result


@flow(name="index-docs-for-trevor", on_failure=[notify_on_completion], on_crashed=[notify_on_completion],
      on_completion=[log_on_success])
def index_docs_flow() -> dict:
    log = get_run_logger()
    if not cfg.DOCS_INDEX_ENABLED:
        log.info("DOCS_INDEX_ENABLED is off; nothing to do")
        return {"enabled": False}
    result = build_and_push(pathlib.Path(str(cfg.DOCS_SOURCE_DIR)), str(cfg.DOCS_SITE_URL),
                            int(cfg.DOCS_SECTION_MAX_WORDS))
    log.info("Docs indexed for Trevor: %s", result)
    record_flow_result(result)
    return result
