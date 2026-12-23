"""
scheduled_tasks/rescan_sub_places.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Nightly: work out again which sub-places each closed visit touched and whether
it is known. SUB_PLACE_RESCAN_MODE: off / shadow (report only) / live.

Run via Prefect
"""

from config.editable import load_overrides
load_overrides()

from prefect import flow

from database.location.sub_places.rescan import rescan
from database.review.sub_place_scan import scan as scan_suggestions
from notifications import record_flow_result, notify_on_completion, log_on_success


@flow(name="Rescan Sub-Places", on_failure=[notify_on_completion], on_crashed=[notify_on_completion], on_completion=[log_on_success])
def rescan_sub_places_flow():
    result = rescan()
    result["suggestions"] = scan_suggestions()
    record_flow_result(result)
    return result
