"""
database/review/unusual_spend.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
The finance ``unusual_spend`` kind: one payment, or one day's total, far above what came before it. Raised by
``unusual_spend_scan`` from the rule in ml/spend_anomalies.py. The card asks one question, was this unusual, and the
answer is the label a later version of the detector learns from. Nothing about the money is ever changed.
``explain`` is deterministic text with no model call; a suggested explanation, when there is one, was stored on the item
by ``unusual_spend_draft``.
"""
import hashlib
import json
from datetime import date

from database.review.registry import Kind, register
from database.transaction.states import moved_money

KIND = "unusual_spend"
DOMAIN = "finance"
VERSION = 1
MAX_ROWS = 12


def ref_key(flag: dict) -> str:
    return f"{flag['type']}|{flag['ref']}"


def nice_day(day: str) -> str:
    d = date.fromisoformat(day)
    return f"{d.day} {d:%b %Y}"


def pounds(value: float) -> str:
    return f"£{value:,.0f}"


def _actions(draft: str = "") -> list[dict]:
    return [
        {"id": "confirm_unusual", "label": "Yes, unusual", "reversible": True, "needs": [],
         "defaults": {"note": draft} if draft else {},
         "consequence": "Records that this was worth flagging. No transaction is changed. Reversible."},
        {"id": "dismiss", "label": "Not unusual", "reversible": True, "needs": ["reason"], "defaults": {},
         "reasons": ["normal_for_me", "planned", "data_wrong", "not_sure", "other"],
         "consequence": "Records why it was not worth flagging and never raises it again. Reversible."},
        {"id": "snooze", "label": "Snooze", "reversible": True, "needs": ["until"], "defaults": {"until": "7d"}, "untils": ["1d", "7d"],
         "consequence": "Hides it for a day or a week. It returns by itself."},
        {"id": "ask_later", "label": "Ask me later", "reversible": True, "needs": [], "defaults": {},
         "consequence": "Moves it to the bottom of the list without deciding."},
    ]


def _day_rows(conn, p: dict) -> list:
    day = conn.execute("SELECT utc_start, utc_end FROM daily_summary WHERE date = ?", (p["day"],)).fetchone()
    if day and day["utc_start"] and day["utc_end"]:
        where, args = "timestamp >= ? AND timestamp < ?", (day["utc_start"], day["utc_end"])
    else:
        where, args = "substr(timestamp, 1, 10) = ?", (p["day"],)
    return conn.execute(
        f"""SELECT id, source, currency, timestamp, amount_gbp, description, merchant, payee, category FROM transactions
            WHERE {where} AND is_internal = 0 AND is_interest = 0 AND {moved_money()} AND amount_gbp < 0
            ORDER BY amount_gbp, timestamp""", args).fetchall()


def explain(conn, item: dict) -> dict:
    p = item["payload"] or {}
    when, gbp, usual = nice_day(p["day"]), pounds(p["gbp"]), pounds(p["usual_gbp"])
    if p["type"] == "payment":
        headline = f"{gbp} at {p['name']} on {when}: well above your usual {p['category']}."
        where = f", {p['n_country']} of them in the same country" if p.get("n_country") else ""
        reason = (f"A usual {p['category']} payment is about {usual}, and 95 in 100 were under {pounds(p['p95_gbp'])}. "
                  f"Judged against {p['n_category']} earlier ones{where}.")
    else:
        headline = f"{gbp} spent on {when}, against about {usual} for a day like it."
        reason = f"Judged against the {p['n_days']} days before it. Rent and travel bookings are not counted."
    marked = {tuple(k) for k in p.get("rows") or []}
    rows = _day_rows(conn, p)
    table = [[str(r["timestamp"])[11:16], str(r["merchant"] or r["payee"] or r["description"] or "")[:50],
              r["category"] or "not yet categorised",
              f"{pounds(-r['amount_gbp'])}{' (flagged)' if (r['id'], r['source'], r['currency']) in marked else ''}"]
             for r in rows]
    table.sort(key=lambda r: not r[3].endswith("(flagged)"))
    draft = p.get("draft") or {}
    ex = {
        "version": VERSION, "type": KIND, "headline": headline, "reason": reason, "cause": None,
        "evidence": {"table": {"columns": ["Time (UTC)", "Payment that day", "Category", "GBP"], "rows": table[:MAX_ROWS]},
                     "diff": None, "more": {"api": {}, "manual": {}}, "truncated": max(0, len(table) - MAX_ROWS)},
        "context": {}, "account": None, "scope": {"source": "transactions", "currency": None}, "actions": _actions(draft.get("text", "")),
        "draft": {"text": draft["text"], "basis": draft.get("basis", "")} if draft.get("text") else None,
        "suggestion": {"action": "ask_later", "confidence": "low", "code": "owner_decides",
                       "reason": "Only you know whether this was unusual.", "params": {}},
        "severity": None, "group_key": f"{KIND}|{p['type']}|{p.get('category') or 'day'}",
    }
    ex["hash"] = hashlib.sha1(json.dumps({k: ex[k] for k in ("headline", "reason", "evidence", "actions", "suggestion", "draft")},
                                         sort_keys=True, default=str).encode()).hexdigest()[:16]
    return ex


def apply(conn, item: dict, action: str, params: dict, ctx: dict) -> dict | None:
    if action != "confirm_unusual":
        return None
    return {"close": ("resolved", "confirmed unusual")}


def undo(conn, item: dict, action_row: dict) -> None:
    """Nothing to reverse: no action changes anything outside the queue."""


register(DOMAIN, KIND, Kind(explain=explain, apply=apply, undo=undo))
