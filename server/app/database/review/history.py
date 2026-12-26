"""
database/review/history.py
~~~~~~~~~~~~~~~~~~~~~~~~~~
"Recent actions": the answers given on the review tabs and the category spot check, newest first, each with whether it
can still be undone.

Card answers are read from ``review_actions`` and undone through ``service.undo`` (one card) or ``bulk.undo`` (a bulk
apply). Spot check answers are not cards: they are kept in ``category_answers`` with the same ``ledger`` a category card
writes, and are undone by the same code.

Closures the system made by itself (a finder or the reconcile run) are not answers and are left out.
"""

import json

from database.review import category_check, service
from database.review.actions import table as actions
from database.review.registry import Conflict

# The log rows that are answers: by the owner or by one of the owner's rules.
_ANSWERS = "a.actor IN ('manual', 'rule') AND a.action NOT IN ('undo', 'wake', 'auto_resolve')"
_WORDS = {"snooze": "Snoozed", "ask_later": "Asked for later", "reopen": "Reopened"}
_NEWER = "Answered again since. Undo the newer answer first."


def _json(v) -> dict:
    return json.loads(v) if v else {}


def _what(row, explanation: dict) -> str:
    """What was chosen, in words."""
    action = row["action"]
    if action in _WORDS:
        return _WORDS[action]
    params, resolution = _json(row["params"]), _json(row["after"]).get("resolution")
    if action == "dismiss":
        reason = params.get("reason")
        return f"Dismissed: {reason.replace('_', ' ')}" if reason else "Not a problem"
    if action == "resolve":
        return "Done"
    label = next((a.get("label") for a in explanation.get("actions", []) if a.get("id") == action), None)
    text = resolution or label or action.replace("_", " ")
    return text[0].upper() + text[1:]


def _blocked(conn, row) -> str | None:
    """Why this card answer cannot be undone from here, or None."""
    if row["undone_at"]:
        return "Undone"
    latest = actions.latest_live(conn, row["item_id"])
    if latest and latest["id"] != row["id"]:
        return _NEWER
    if row["action"] in ("snooze", "ask_later"):
        if row["status"] != "open":
            return "This card has closed since."
        if row["action"] == "snooze" and not row["snoozed_until"]:
            return "The snooze has ended."
    return None


def _card_entries(conn, domain: str, limit: int) -> list[dict]:
    groups = conn.execute(
        "SELECT a.batch_id AS batch_id, MAX(a.id) AS last_id, COUNT(*) AS n "
        "FROM review_actions a JOIN review_queue q ON q.id = a.item_id "
        f"WHERE q.domain = ? AND {_ANSWERS} "
        "GROUP BY COALESCE(a.batch_id, 'a' || a.id) ORDER BY last_id DESC LIMIT ?", (domain, limit)).fetchall()
    select = ("SELECT a.id, a.item_id, a.action, a.actor, a.params, a.after, a.created_at, a.undone_at, q.title, "
              "q.explanation, q.status, q.snoozed_until FROM review_actions a JOIN review_queue q ON q.id = a.item_id ")
    rules = {r["id"]: r["name"] for r in conn.execute("SELECT id, name FROM review_rules").fetchall()}
    out = []
    for g in groups:
        if g["batch_id"]:
            rows = conn.execute(select + f"WHERE a.batch_id = ? AND {_ANSWERS} ORDER BY a.id DESC", (g["batch_id"],)).fetchall()
        else:
            rows = conn.execute(select + "WHERE a.id = ?", (g["last_id"],)).fetchall()
        row, explanation = rows[0], _json(rows[0]["explanation"])
        blocked = [_blocked(conn, r) for r in rows]
        live = sum(1 for b in blocked if b is None)
        many = len(rows) > 1
        note = None
        if not live:
            note = blocked[0] if len(set(blocked)) == 1 else "Changed since. Nothing left to undo."
        elif live < len(rows):
            note = f"{len(rows) - live} of {len(rows)} can no longer be undone."
        rule_id = _json(row["params"]).get("rule_id")
        out.append({
            "kind": "batch" if g["batch_id"] else "action",
            "id": g["batch_id"] or row["id"],
            "at": row["created_at"],
            "title": f"{len(rows)} cards together" if many else explanation.get("headline") or row["title"],
            "what": _what(row, explanation),
            "count": len(rows),
            "rule": (rules.get(rule_id) or "a rule") if row["actor"] == "rule" else None,
            "can_undo": live > 0,
            "note": note,
        })
    return out


def _newer_answer(conn, row) -> bool:
    return conn.execute(
        "SELECT 1 FROM category_answers WHERE tx_id = ? AND source = ? AND currency = ? AND id > ? AND undone_at IS NULL",
        (row["tx_id"], row["source"], row["currency"], row["id"])).fetchone() is not None


def _spot_entries(conn, limit: int) -> list[dict]:
    rows = conn.execute(
        "SELECT c.*, t.merchant, t.description, t.amount, t.timestamp FROM category_answers c "
        "LEFT JOIN transactions t ON t.id = c.tx_id AND t.source = c.source AND t.currency = c.currency "
        "ORDER BY c.id DESC LIMIT ?", (limit,)).fetchall()
    out = []
    for r in rows:
        ledger = json.loads(r["ledger"])
        chosen, before = ledger["set"], ledger["before"]
        verb = "Confirmed" if all(chosen[k] == before[k] for k in ("category", "sub_category")) else "Changed to"
        name = r["merchant"] or r["description"] or "Transaction"
        parts = [name]
        if r["amount"] is not None:
            parts.append(f"{r['amount']:.2f} {r['currency']}")
        if r["timestamp"]:
            parts.append(str(r["timestamp"])[:10])
        note = "Undone" if r["undone_at"] else _NEWER if _newer_answer(conn, r) else None
        out.append({
            "kind": "category", "id": r["id"], "at": r["created_at"], "title": " · ".join(parts),
            "what": f"{verb} {chosen['category']} / {chosen['sub_category']}", "count": 1, "rule": None,
            "can_undo": note is None, "note": note, "tx": f"{r['source']}|{r['currency']}|{r['tx_id']}",
        })
    return out


def recent(conn, domain: str, limit: int = 20) -> dict:
    """The newest ``limit`` answers on one hub. ``more`` says whether older ones exist."""
    entries = _card_entries(conn, domain, limit + 1)
    if domain == "finance":
        entries += _spot_entries(conn, limit + 1)
        entries.sort(key=lambda e: e["at"], reverse=True)       # stable: each source is already newest first
    return {"items": entries[:limit], "more": len(entries) > limit}


def undo_category_answer(conn, answer_id: int) -> dict:
    """Put a transaction back as it was before one spot check answer. Raises NotFound, ValueError or Conflict."""
    row = conn.execute("SELECT * FROM category_answers WHERE id = ?", (answer_id,)).fetchone()
    if row is None:
        raise service.NotFound(f"no category answer {answer_id}")
    if row["undone_at"]:
        raise ValueError("that answer was already undone")
    if _newer_answer(conn, row):
        raise ValueError("undo the newer answer for this transaction first")
    ledger = json.loads(row["ledger"])
    feedback = conn.execute("SELECT reviewed_at FROM category_feedback WHERE id = ? AND source = ? AND currency = ?",
                            (row["tx_id"], row["source"], row["currency"])).fetchone()
    if feedback is None or feedback["reviewed_at"] != ledger["feedback_at"]:
        raise Conflict("this transaction has been answered again since, so it was left as it is")
    category_check.undo(conn, None, {"after": {"ledger": ledger}})     # raises Conflict if the category changed since
    conn.execute("UPDATE category_answers SET undone_at = strftime('%Y-%m-%dT%H:%M:%SZ', 'now') WHERE id = ?", (answer_id,))
    conn.commit()
    return {"id": answer_id}
