"""
database/review/service.py
~~~~~~~~~~~~~~~~~~~~~~~~~~
Detail, actions and undo for review items, on top of the queue, the audit log and the per-kind registry.

Every function takes the caller's connection and commits itself, so a route is one call. Nothing here deletes data:
an action changes the item's queue state (and, for ``edit`` only, one money row, after a snapshot), writes one row to
``review_actions`` and can be undone while it is the newest live action on the item.
"""

import json
import logging
from datetime import date, datetime, timedelta, timezone

from database.review import registry
from database.review.actions import table as actions
from database.review.queue import _row, table as queue
from database.review.registry import Conflict

DISMISS_REASONS = ("fee_folded", "bank_rounding", "known_quirk", "before_link_date", "zero_amount", "bad_fix", "real_travel", "not_a_place", "separate_places", "circle_is_right", "pin_is_right", "normal_for_me", "planned", "data_wrong", "not_sure", "other")
logger = logging.getLogger(__name__)
STATE_COLS = ("status", "resolution", "resolved_at", "resolved_by", "snoozed_until", "deferred_at")


class NotFound(Exception):
    pass


def _run_after(after_commit) -> None:
    """Run a kind's follow-up once its change is committed. A failure is logged: the change itself has happened."""
    if callable(after_commit):
        try:
            after_commit()
        except Exception:
            logger.warning("Follow-up after a review action failed", exc_info=True)


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _load(conn, item_id: int) -> dict:
    r = conn.execute("SELECT * FROM review_queue WHERE id = ?", (item_id,)).fetchone()
    if r is None:
        raise NotFound(f"no review item {item_id}")
    return _row(r)


def _state(item: dict) -> dict:
    return {c: item.get(c) for c in STATE_COLS}


def _set_state(conn, item_id: int, state: dict) -> None:
    sets = ", ".join(f"{c} = ?" for c in STATE_COLS)
    conn.execute(f"UPDATE review_queue SET {sets} WHERE id = ?", (*[state.get(c) for c in STATE_COLS], item_id))


# --- explanation -----------------------------------------------------------------------------------------------------

def annotate(conn, item_id: int, force: bool = False) -> dict | None:
    """Make sure the item holds an up-to-date explanation and the columns derived from it. Returns the explanation, or
    None for a kind that has none. The stored text is rewritten only when the underlying rows changed (its hash)."""
    item = _load(conn, item_id)
    kind = registry.get(item["domain"], item["kind"])
    if kind is None:
        return None
    fresh = kind.explain(conn, item)
    stored = item.get("explanation")
    if stored and stored.get("hash") == fresh["hash"] and not force:
        return stored
    sug = fresh["suggestion"]
    conn.execute(
        "UPDATE review_queue SET explanation = ?, severity = ?, suggested_action = ?, confidence = ?, reason_code = ?, "
        "group_key = ? WHERE id = ?",
        (json.dumps(fresh, default=str), fresh["severity"], sug["action"], sug["confidence"], sug["code"],
         fresh["group_key"], item_id))
    conn.commit()
    return fresh


def detail(conn, item_id: int) -> dict:
    """The item, its explanation, and its history."""
    annotate(conn, item_id)
    item = _load(conn, item_id)
    return {"item": item, "history": actions.history(conn, item_id)}


def backfill(conn, limit: int = 500, refresh: bool = False) -> dict:
    """Explain every open item that has no explanation yet (``refresh``: rebuild every open item's explanation, which
    rewrites only those whose rows or wording changed). Writes only to review_queue."""
    where = "" if refresh else "AND explanation IS NULL"
    ids = [r[0] for r in conn.execute(
        f"SELECT id FROM review_queue WHERE status = 'open' {where} AND kind IN ('txn_mismatch', 'sleep_overlap', 'suspicious_jump', 'unnamed_place', 'category_check', 'unusual_spend', 'ml_phase_change', 'ml_stretch_purpose', 'ml_day_type_name', 'detected_flight') ORDER BY id LIMIT ?", (limit,))]
    done, failed = 0, []
    for i in ids:
        try:
            if annotate(conn, i):
                done += 1
        except Exception as exc:        # one odd item must not stop the rest
            failed.append({"id": i, "error": str(exc)[:200]})
    return {"explained": done, "failed": failed}


# --- snooze ----------------------------------------------------------------------------------------------------------

def _snooze_value(conn, item: dict, until) -> str:
    """ISO date, or "upload>YYYY-MM-DD" for "until the next statement upload for this account"."""
    today = date.today()
    s = str(until or "next_upload")
    if s == "next_upload":
        scope = (item.get("explanation") or {}).get("scope") or {}
        from database.review.txn_mismatch import statement_newest
        newest = statement_newest(conn, scope.get("source", ""), scope.get("currency", "")) or today.isoformat()
        return f"upload>{newest}"
    if s.endswith("d") and s[:-1].isdigit():
        return (today + timedelta(days=int(s[:-1]))).isoformat()
    date.fromisoformat(s)           # ValueError if not a date
    return s


def wake_snoozed(conn, today: date | None = None) -> int:
    """Return snoozed items whose time has come: the date passed, or newer statement rows arrived. Returns how many."""
    from database.review.txn_mismatch import statement_newest
    today = today or date.today()
    woken = 0
    for r in conn.execute("SELECT id, snoozed_until, explanation FROM review_queue "
                          "WHERE status = 'open' AND snoozed_until IS NOT NULL").fetchall():
        until, wake = r["snoozed_until"], False
        if until.startswith("upload>"):
            scope = (json.loads(r["explanation"]) if r["explanation"] else {}).get("scope") or {}
            newest = statement_newest(conn, scope.get("source", ""), scope.get("currency", ""))
            wake = bool(newest and newest > until[7:])
        else:
            wake = until <= today.isoformat()
        if wake:
            item = _load(conn, r["id"])
            before = _state(item)
            after = {**before, "snoozed_until": None}
            _set_state(conn, r["id"], after)
            actions.log(conn, r["id"], "wake", "auto", before=before, after=after, note=f"snooze ended ({until})")
            woken += 1
    conn.commit()
    return woken


# --- perform / undo --------------------------------------------------------------------------------------------------

def perform(conn, item_id: int, action: str, params: dict | None = None, note: str | None = None,
            actor: str = "manual", snapshot=None, batch_id: str | None = None, expected: str | None = None) -> dict:
    """Run one action on an open item. ``snapshot`` is a no-argument callable that backs the database up (called only
    before a write to a money row). ``expected`` is the hash of the explanation the person was looking at; if the card
    has changed since, nothing is done. Raises NotFound, ValueError (bad request) or Conflict."""
    params = params or {}
    item = _load(conn, item_id)
    if item["status"] != "open":
        if expected and item.get("resolved_by") == "auto":
            raise Conflict("This card was updated and no longer applies.")
        raise ValueError("this item is already closed; reopen it first")
    explanation = annotate(conn, item_id)
    item = _load(conn, item_id)
    if expected and explanation and explanation.get("hash") != expected:
        raise Conflict("This card has just been updated. Check it and press again.")
    offered = {a["id"] for a in (explanation or {}).get("actions", [])}
    if explanation and action not in offered:
        raise ValueError(f"{action!r} is not offered for this item (offered: {', '.join(sorted(offered))})")
    before = _state(item)
    new = dict(before)
    ledger, snap, after_commit = None, None, None
    if action == "dismiss":
        reason = params.get("reason")
        if reason not in DISMISS_REASONS:
            raise ValueError(f"reason must be one of {', '.join(DISMISS_REASONS)}")
        extra = (params.get("note") or note or "").strip()[:300]
        new.update(status="dismissed", resolution=f"{reason}: {extra}" if extra else reason, resolved_at=_now(),
                   resolved_by=actor, snoozed_until=None)
    elif action == "snooze":
        new.update(snoozed_until=_snooze_value(conn, item, params.get("until")))
    elif action == "ask_later":
        new.update(deferred_at=_now())
    else:
        kind = registry.get(item["domain"], item["kind"])
        out = kind.apply(conn, item, action, params, {"snapshot": snapshot}) if kind else None
        if out is None:
            raise ValueError(f"unknown action {action!r}")
        status, resolution = out["close"]
        new.update(status=status, resolution=resolution, resolved_at=_now(), resolved_by=actor, snoozed_until=None)
        ledger, snap, after_commit = out.get("ledger"), out.get("snapshot"), out.get("after_commit")
    _set_state(conn, item_id, new)
    after = {**new, **({"ledger": ledger} if ledger else {})}
    action_id = actions.log(conn, item_id, action, actor, params, note, before, after, snap, batch_id=batch_id)
    conn.commit()
    _run_after(after_commit)
    return {"action_id": action_id, "item": _load(conn, item_id)}


def answer(conn, item_id: int, action: str, params: dict | None = None, actor: str = "manual") -> dict:
    """Answer a card, or change the answer of a closed one, for a kind whose ``apply`` allows either. Unlike
    ``perform`` it takes no account of what the card offers: ``apply`` checks the answer. Undo puts back the state the
    card had, earlier answer included. Commits."""
    annotate(conn, item_id)
    item = _load(conn, item_id)
    before = _state(item)
    kind = registry.get(item["domain"], item["kind"])
    out = kind.apply(conn, item, action, params or {}, {}) if kind else None
    if out is None:
        raise ValueError(f"unknown action {action!r}")
    status, resolution = out["close"]
    new = {**before, "status": status, "resolution": resolution, "resolved_at": _now(), "resolved_by": actor,
           "snoozed_until": None}
    _set_state(conn, item_id, new)
    ledger = out.get("ledger")
    action_id = actions.log(conn, item_id, action, actor, params or {}, None, before,
                            {**new, **({"ledger": ledger} if ledger else {})})
    conn.commit()
    return {"action_id": action_id, "item": _load(conn, item_id)}


def undo(conn, action_id: int, actor: str = "manual") -> dict:
    """Reverse an action: restore the item's queue state and any money row it changed. Only the newest live action on
    an item can be undone. Raises NotFound, ValueError or Conflict."""
    row = actions.get(conn, action_id)
    if row is None:
        raise NotFound(f"no review action {action_id}")
    if row["action"] == "undo" or row["undone_at"]:
        raise ValueError("that action is an undo or was already undone")
    if (latest := actions.latest_live(conn, row["item_id"])) and latest["id"] != action_id:
        raise ValueError(f"undo the newer action ({latest['id']}: {latest['action']}) first")
    item = _load(conn, row["item_id"])
    kind = registry.get(item["domain"], item["kind"])
    after_commit = None
    if kind and (row.get("after") or {}).get("ledger"):
        after_commit = kind.undo(conn, item, row)              # raises Conflict before anything is changed
    cur = _state(item)
    _set_state(conn, item["id"], {c: (row["before"] or {}).get(c) for c in STATE_COLS})
    undo_id = actions.log(conn, item["id"], "undo", actor, before=cur, after=_state(_load(conn, item["id"])), undoes=action_id)
    actions.mark_undone(conn, action_id, undo_id)
    conn.commit()
    _run_after(after_commit)
    return {"undo_id": undo_id, "item": _load(conn, item["id"])}


def log_legacy(conn, item_id: int, action: str, before: dict, after: dict, resolution: str | None) -> int:
    """Audit row for the original resolve / dismiss / reopen routes, which change queue state directly."""
    aid = actions.log(conn, item_id, action, "manual", {"resolution": resolution}, None,
                      {c: before.get(c) for c in STATE_COLS}, {c: after.get(c) for c in STATE_COLS})
    conn.commit()
    return aid
