"""
database/review/spend_note.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Review kind ambiguous_spend_note: a spend note that fits more than one payment. The card lists the payments, one tap
each, plus "None of these". Picking one pairs the note (as a hand pairing); "None of these" leaves it unpaired for good,
and it can still be paired from the Transactions page.
"""
from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone

import config.general as cfg
from database.journal import timing
from database.review.registry import Kind, register
from spend_notes import match

DOMAIN, KIND = "finance", "ambiguous_spend_note"
VERSION = 1
_NOTE_COLS = ("status", "matched_tx_id", "matched_tx_source", "matched_tx_currency", "match_method", "matched_at",
              "matched_table")


def _note(conn, note_id: str):
    return match._cur(conn).execute("SELECT * FROM spend_notes WHERE id = ? AND deleted_at IS NULL", (note_id,)).fetchone()


def _candidates(conn, note) -> list[tuple[str, object]]:
    """(table, main leg) for each payment the note could still be: what the matcher would see now."""
    for table in match._tables(conn):
        groups = match._candidates(conn, note, float(cfg.SPEND_NOTE_MATCH_HOURS), table)
        if groups:
            return [(table, match._primary(g, note)) for g in groups]
    return []


def _action_id(row) -> str:
    return f'pay:{row["id"]}:{row["source"]}:{row["currency"]}'


def _when(transitions, ts: str) -> str:
    local = timing.to_local(transitions, match._utc(ts))
    return f"{local.day} {local:%b %H:%M}"


def explain(conn, item: dict) -> dict:
    if item["status"] != "open" and item.get("explanation"):
        return item["explanation"]        # an answered card keeps what was asked
    note = _note(conn, item["ref_key"])
    found = _candidates(conn, note) if note is not None and note["status"] == "ambiguous" else []
    transitions = timing.load_transitions(conn) if found else []
    rows, actions = [], []
    for _, r in found:
        amount = f'{abs(r["amount"]):.2f} {r["currency"]}'
        when = "" if match._date_only(r) else _when(transitions, r["timestamp"])
        rows.append([amount, when or r["timestamp"][:10], r["description"] or ""])
        actions.append({"id": _action_id(r), "chip": True, "label": f"{amount}, {when}" if when else amount,
                        "needs": [], "defaults": {}, "consequence": None})
    actions.append({"id": "none_of_these", "chip": True, "label": "None of these", "needs": [], "defaults": {},
                    "consequence": "The note stays unpaired. You can still pair it from Transactions."})
    actions.append({"id": "ask_later", "label": "Ask me later", "needs": []})
    code = "several" if found else "gone"
    reason = (f"{len(found)} payments fit this note." if found
              else "No payment is waiting for this note any more.")
    said = f'{note["amount"]:.2f} {note["currency"]}, ' if note is not None and note["amount"] is not None else ""
    ex = {"version": VERSION, "type": KIND,
          "headline": f'Which payment was “{note["description"][:60]}”?' if note is not None else "This note was deleted",
          "reason": said + reason, "cause": {"code": code, "text": reason},
          "evidence": {"table": {"columns": ["Amount", "When", "Payment"], "rows": rows}, "diff": None,
                       "more": {"api": {}, "manual": {}}, "truncated": 0},
          "context": {}, "account": None, "scope": {"source": note["bank"] if note is not None else None, "currency": None},
          "actions": actions, "suggestion": {"action": None, "confidence": "low", "code": code, "reason": "", "params": {}},
          "severity": None, "group_key": f"{KIND}|{code}"}
    ex["hash"] = hashlib.sha1(json.dumps({k: ex[k] for k in ("headline", "reason", "evidence", "actions")},
                                         sort_keys=True, default=str).encode()).hexdigest()[:16]
    return ex


def apply(conn, item: dict, action: str, params: dict, ctx: dict) -> dict | None:
    if action != "none_of_these" and not action.startswith("pay:"):
        return None
    note = _note(conn, item["ref_key"])
    if note is None or note["status"] != "ambiguous":
        if action == "none_of_these":
            return {"close": ("resolved", "nothing left to pair")}
        raise ValueError("This note is no longer waiting for a payment")
    ledger = {"table": "spend_notes", "note_id": note["id"], "old": {c: note[c] for c in _NOTE_COLS}}
    if action == "none_of_these":
        conn.execute("UPDATE spend_notes SET status = 'expired' WHERE id = ?", (note["id"],))
        close = ("dismissed", "none of these")
    else:
        picked = next(((t, r) for t, r in _candidates(conn, note) if _action_id(r) == action), None)
        if picked is None:
            raise ValueError("That payment is not available for this note any more")
        table, row = picked
        now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        match._set_matched(conn, note["id"], row, "manual", now, table)
        close = ("resolved", "paired by hand")
    ledger["new_status"] = "expired" if action == "none_of_these" else "matched"
    return {"close": close, "ledger": ledger}


def undo(conn, item: dict, action_row: dict) -> None:
    led = (action_row.get("after") or {}).get("ledger") or {}
    if led.get("table") != "spend_notes":
        return
    sets = ", ".join(f"{c} = ?" for c in _NOTE_COLS)
    conn.execute(f"UPDATE spend_notes SET {sets} WHERE id = ?", (*[led["old"][c] for c in _NOTE_COLS], led["note_id"]))


register(DOMAIN, KIND, Kind(explain=explain, apply=apply, undo=undo))
