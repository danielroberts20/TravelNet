"""
database/review/category_check.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
The ``category_check`` kind (domain ``finance``): a spot check of one transaction the model categorised on its own.

Items are not raised by a finder. The categorise flow raises one for each row it filed with low confidence
(``category_scan.raise_unsure``), and ``category_scan.raise_sample`` pulls a weighted random sample (rows the model was unsure
about come up more often) so the owner can keep a rolling check of the model; the Finance Review tab's "Pull a category
sample" button calls it. The owner either confirms the pair or sets a different one; both write the same
``category_feedback`` row the old Categories page wrote, and set the transaction's category with confidence 1.0.

Explanations are deterministic text from the stored row and the owner's earlier decisions on look-alike transactions. The
only data this kind changes is the transaction's category, sub-category and confidence, and the feedback row; Undo puts all
three back.
"""

import hashlib
import json
from datetime import datetime, timezone

from config.general import TRANSACTION_SUBCATEGORIES
from database.review.registry import Conflict, Kind, register
from database.transaction.lookalikes import is_unique_for_merchant, load_candidates, lookalikes, suggest_category
from database.transaction.similarity import SAME, merchant_text

DOMAIN, KIND = "finance", "category_check"
SURE = 0.9                       # at or above this the model was confident


def ref_key(source: str, currency: str, tx_id: str) -> str:
    return f"{source}|{currency}|{tx_id}"


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _hash(ex: dict) -> str:
    return hashlib.sha1(json.dumps({k: ex[k] for k in ("headline", "reason", "evidence", "actions", "suggestion")},
                                   sort_keys=True, default=str).encode()).hexdigest()[:16]


def _tx(conn, p: dict):
    return conn.execute(
        "SELECT id, source, currency, timestamp, amount, amount_gbp, description, merchant, payee, category, sub_category, confidence "
        "FROM transactions WHERE id = ? AND source = ? AND currency = ?", (p.get("id"), p.get("source"), p.get("currency"))).fetchone()


def _actions() -> list[dict]:
    return [
        {"id": "confirm_category", "label": "Looks right", "reversible": True, "needs": [], "defaults": {},
         "consequence": "Keeps the category, marks the row as checked by you and counts it as a correct guess. Reversible."},
        {"id": "set_category", "label": "Set another category", "reversible": True, "needs": ["category", "sub_category"], "defaults": {},
         "consequence": "Changes the category and sub-category on this transaction, marks it as corrected by you and teaches the look-alike hints. Reversible."},
        {"id": "dismiss", "label": "Skip with a reason", "reversible": True, "needs": ["reason"], "defaults": {}, "reasons": ["not_sure", "other"],
         "consequence": "Takes it out of the check without deciding. The transaction keeps its category and is not sampled again."},
        {"id": "snooze", "label": "Snooze", "reversible": True, "needs": ["until"], "defaults": {"until": "7d"}, "untils": ["1d", "7d"],
         "consequence": "Hides it for a day or a week. It returns by itself."},
        {"id": "ask_later", "label": "Ask me later", "reversible": True, "needs": [], "defaults": {},
         "consequence": "Moves it to the bottom of the list without deciding."},
    ]


def explain(conn, item: dict) -> dict:
    p = item["payload"] or {}
    r = _tx(conn, p)
    if r is None:
        raise ValueError("the transaction behind this item is gone")
    row = dict(r)
    cat, sub, conf = row["category"], row["sub_category"], row["confidence"]
    who = merchant_text(row) or "a transaction"
    day = str(row["timestamp"] or "")[:10]
    money = f"{row['amount']:.2f} {row['currency']}"
    unsure = (conf is not None and conf < SURE) or cat == "Miscellaneous"
    found = lookalikes(load_candidates(conn), row)
    hint = suggest_category(found)
    similar = len(found[SAME])
    unique = is_unique_for_merchant(found)

    rows = [["Merchant", who], ["Amount", money + (f" (£{row['amount_gbp']:.2f})" if row["amount_gbp"] is not None and row["currency"] != "GBP" else "")],
            ["Date", day], ["Model chose", f"{cat} / {sub}"], ["Model confidence", "unknown" if conf is None else f"{conf * 100:.0f}%"],
            ["Look-alikes", "none" if not similar else f"{similar} similar" + (f", you decided {hint['count']} of {hint['of']}" if hint else "")]]
    cause, sug = None, None
    if hint and (hint["category"], hint["sub_category"]) != (cat, sub):
        strong = hint["count"] >= 3 and hint["count"] == hint["of"]
        cause = {"code": "lookalike_differs", "text": f"You usually file this merchant under {hint['category']} / {hint['sub_category']} ({hint['count']} of {hint['of']} earlier decisions)."}
        sug = {"action": "set_category", "confidence": "high" if strong else "medium", "code": "lookalike_differs",
               "reason": f"Your earlier decisions on look-alikes say {hint['category']} / {hint['sub_category']}.",
               "params": {"category": hint["category"], "sub_category": hint["sub_category"]}}
    elif hint:
        sug = {"action": "confirm_category", "confidence": "high", "code": "matches_history",
               "reason": f"It matches what you decided for {hint['count']} look-alike transaction(s).", "params": {}}
    elif not unsure:
        sug = {"action": "confirm_category", "confidence": "high" if (conf or 0) >= 0.97 else "medium", "code": "model_sure",
               "reason": f"The model was {conf * 100:.0f}% sure and nothing you decided contradicts it.", "params": {}}
    else:
        why = "Miscellaneous is a catch-all" if cat == "Miscellaneous" else f"the model was only {conf * 100:.0f}% sure"
        cause = {"code": "unsure", "text": f"A closer look is worth it: {why}" + ("; this amount is unusual for the merchant." if unique else ".")}
        sug = {"action": "ask_later", "confidence": "low", "code": "unsure",
               "reason": "Nothing to go on: pick the right category or confirm it if it is fine.", "params": {}}
    ex = {
        "version": 1, "type": KIND,
        "headline": f"The model filed {who} ({money}, {day}) under {cat} / {sub}. Is that right?",
        "reason": ("The categoriser was not sure about this one when it filed it, so it is asking you." if p.get("why") == "unsure"
                   else "A rolling spot check of automatic categories: rows the model was unsure about come up more often."),
        "cause": cause,
        "evidence": {"table": {"columns": ["", ""], "rows": rows}, "diff": None, "more": {"api": {}, "manual": {}}, "truncated": 0},
        "context": {}, "account": None, "scope": {"source": row["source"], "currency": row["currency"]},
        "actions": _actions(), "suggestion": sug, "severity": None, "group_key": None, "links": [],
    }
    ex["hash"] = _hash(ex)
    return ex


def apply(conn, item: dict, action: str, params: dict, ctx: dict) -> dict | None:
    if action not in ("confirm_category", "set_category"):
        return None
    p = item["payload"] or {}
    r = _tx(conn, p)
    if r is None:
        raise ValueError("the transaction behind this item is gone")
    if action == "confirm_category":
        category, sub = r["category"], r["sub_category"]
    else:
        category, sub = (params or {}).get("category"), (params or {}).get("sub_category")
        if sub not in TRANSACTION_SUBCATEGORIES.get(category, []):
            raise ValueError("That category and sub-category do not go together")
    key = (p["id"], p["source"], p["currency"])
    prior = conn.execute("SELECT * FROM category_feedback WHERE id = ? AND source = ? AND currency = ?", key).fetchone()
    before = {"category": r["category"], "sub_category": r["sub_category"], "confidence": r["confidence"]}
    original = ((prior["original_category"], prior["original_sub_category"], prior["original_confidence"]) if prior
                else (r["category"], r["sub_category"], r["confidence"]))
    verdict = "confirmed" if (category, sub) == (original[0], original[1]) else "corrected"
    conn.execute(
        "INSERT INTO category_feedback (id, source, currency, category, sub_category, original_category, original_sub_category, "
        "original_confidence, verdict, reviewed_at) VALUES (?,?,?,?,?,?,?,?,?,?) "
        "ON CONFLICT(id, currency, source) DO UPDATE SET category = excluded.category, sub_category = excluded.sub_category, "
        "verdict = excluded.verdict, reviewed_at = excluded.reviewed_at",
        (key[0], key[1], key[2], category, sub, *original, verdict, _now()))
    conn.execute("UPDATE transactions SET category = ?, sub_category = ?, confidence = 1.0 WHERE id = ? AND source = ? AND currency = ?",
                 (category, sub, *key))
    return {"close": ("resolved", f"{verdict}: {category} / {sub}"),
            "before": before, "after": {"category": category, "sub_category": sub, "verdict": verdict},
            "ledger": {"table": "transactions", "key": list(key), "before": before, "set": {"category": category, "sub_category": sub},
                       "feedback_before": dict(prior) if prior else None}}


def undo(conn, item: dict, action_row: dict) -> None:
    led = (action_row.get("after") or {}).get("ledger") or {}
    if led.get("table") != "transactions" or not led.get("key"):
        return
    tx_id, source, currency = led["key"]
    cur = conn.execute("SELECT category, sub_category FROM transactions WHERE id = ? AND source = ? AND currency = ?",
                       (tx_id, source, currency)).fetchone()
    if cur is None:
        return
    if (cur["category"], cur["sub_category"]) != (led["set"]["category"], led["set"]["sub_category"]):
        raise Conflict("the category has been changed since; set it by hand instead")
    b = led["before"]
    conn.execute("UPDATE transactions SET category = ?, sub_category = ?, confidence = ? WHERE id = ? AND source = ? AND currency = ?",
                 (b["category"], b["sub_category"], b["confidence"], tx_id, source, currency))
    conn.execute("DELETE FROM category_feedback WHERE id = ? AND source = ? AND currency = ?", (tx_id, source, currency))
    old = led.get("feedback_before")
    if old:
        cols = list(old)
        conn.execute(f"INSERT INTO category_feedback ({', '.join(cols)}) VALUES ({', '.join('?' * len(cols))})", [old[c] for c in cols])


register(DOMAIN, KIND, Kind(explain=explain, apply=apply, undo=undo))
