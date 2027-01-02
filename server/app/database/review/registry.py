"""
database/review/registry.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~
Each review kind registers how it explains itself and what its own actions do, so a new kind needs no new screen.

    explain(conn, item) -> dict      the explanation: headline, reason, cause, evidence, context, actions, suggestion,
                                     scope (see database/review/txn_mismatch.py for the shape)
    apply(conn, item, action, params, ctx) -> dict | None
                                     run a kind-specific action ("accept_api", "edit", ...). Returns
                                     {"close": (status, resolution) | None, "before": {...}, "after": {...},
                                     
                                      "ledger": {...} | None, "after_commit": callable (optional)}. Returns None
                                      for an action the kind does not own.
    undo(conn, item, action_row)     reverse any change the action made, only called when it returned a ledger; may
                                     return a callable to run after the commit (queue state is restored by the
                                     service). Raise ``Conflict`` if the data changed since and a clean undo is unsafe.

The generic actions (dismiss, snooze, ask_later) are handled by database/review/service.py for every kind.
"""

from dataclasses import dataclass
from typing import Callable


class Conflict(Exception):
    """An undo would overwrite something that changed since the action ran."""


@dataclass
class Kind:
    explain: Callable
    apply: Callable
    undo: Callable


_KINDS: dict[tuple[str, str], Kind] = {}


def register(domain: str, kind: str, impl: Kind) -> None:
    _KINDS[(domain, kind)] = impl


def get(domain: str, kind: str) -> Kind | None:
    _load()
    return _KINDS.get((domain, kind))


_loaded = False


def _load() -> None:
    """Import the kinds once. Done lazily so importing the registry never pulls in the banking code."""
    global _loaded
    if not _loaded:
        _loaded = True
        from database.review import category_check, detected_flight, health_spot_check, location_review, low_sleep, ml_cluster_suggestion, ml_day_type_name, ml_journey_mode, ml_phase_change, ml_place_type, ml_stretch_purpose, ml_surprise_day, sleep_overlap, spend_note, sub_place_duplicates, sub_place_review, txn_mismatch, unusual_spend  # noqa: F401  (each registers itself)
