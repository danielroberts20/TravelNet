"""
database/transaction/lookalikes.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Finding transactions that look like a given one, using the rules in ``similarity``.

Used for the "X was previously categorised as Y / Z. Use the same?" hint on the category review page, for previewing a
friendly-name rule before it is applied, and for the review items raised when an amount is unusual for its merchant.

``load_candidates`` reads the table once; ``lookalikes`` and ``suggest_category`` then work on that list in memory, so
a page of ten rows does one query, not ten. Internal transfers are left out: they have no merchant worth matching.
"""

from collections import Counter

from database.transaction.similarity import (
    DISTANT, NAME_THRESHOLD, SAME, UNIQUE, amount_relation, key_score, merchant_key, merchant_text,
)
from database.transaction.visits import mark_visits, representatives


def tx_key(row) -> str:
    return f"{row['id']}|{row['source']}|{row['currency']}"


def load_candidates(conn) -> list[dict]:
    """Every non-internal transaction with its reduced merchant key and whether the owner has reviewed its category."""
    rows = conn.execute(
        """
        SELECT t.id, t.source, t.currency, t.timestamp, t.amount, t.merchant, t.payee, t.description,
               t.category, t.sub_category, t.confidence, f.verdict AS reviewed
        FROM transactions t
        LEFT JOIN category_feedback f ON f.id = t.id AND f.source = t.source AND f.currency = t.currency
        WHERE t.is_internal = 0
        """
    ).fetchall()
    out = []
    for r in rows:
        d = dict(r)
        d["key"] = merchant_key(merchant_text(d))
        out.append(d)
    return mark_visits(out)


def lookalikes(candidates: list[dict], anchor: dict, *, threshold: float = NAME_THRESHOLD) -> dict:
    """Rows with the same merchant as ``anchor``, split by how close the amount is.

    Returns ``{"same": [...], "distant": [...], "unique": [...]}``; each row carries its ``score``. ``anchor`` is a dict
    with id, source, currency, amount and a merchant/payee/description. The anchor itself is never in the result.

    Amounts are compared per visit (see ``visits``): a payment and its tip are one entry, at their total.
    """
    akey = merchant_key(merchant_text(anchor))
    me = (anchor.get("id"), anchor.get("source"), anchor.get("currency"))
    out = {SAME: [], DISTANT: [], UNIQUE: []}
    if not akey:
        return out
    mine = next((c for c in candidates if (c["id"], c["source"], c["currency"]) == me), None)
    amount = mine["visit_amount"] if mine else anchor["amount"]
    currency = mine["visit_currency"] if mine else anchor["currency"]
    others = representatives(
        c for c in candidates
        if (c["id"], c["source"], c["currency"]) != me and not (mine and c["visit"] == mine["visit"])
    )
    memo: dict[str, float] = {}
    for c in others:
        if c["visit_currency"] != currency:
            continue
        score = memo.get(c["key"])
        if score is None:
            score = memo[c["key"]] = key_score(akey, c["key"])
        if score < threshold:
            continue
        out[amount_relation(c["visit_amount"], amount)].append({**c, "score": round(score, 3)})
    for rows in out.values():
        rows.sort(key=lambda r: (-r["score"], r["timestamp"]), reverse=False)
    return out


def suggest_category(found: dict) -> dict | None:
    """The category the owner most often chose for the look-alikes, or None.

    Only rows the owner reviewed count (a model guess is not a decision). If the amount is unique for this merchant
    there are no "same" rows to learn from, so there is no suggestion: that row is probably a different kind of
    purchase.
    """
    decided = [r for r in found[SAME] if r.get("reviewed") and r.get("category")]
    if not decided:
        return None
    counts = Counter((r["category"], r["sub_category"]) for r in decided)
    (category, sub_category), n = counts.most_common(1)[0]
    example = next(r for r in decided if (r["category"], r["sub_category"]) == (category, sub_category))
    return {
        "category": category,
        "sub_category": sub_category,
        "count": n,
        "of": len(decided),
        "example": {"merchant": merchant_text(example), "amount": example["amount"], "currency": example["currency"],
                    "timestamp": example["timestamp"]},
    }


def is_unique_for_merchant(found: dict) -> bool:
    """True when the merchant has been seen before but never at an amount like this one."""
    return not found[SAME] and bool(found[UNIQUE]) and not found[DISTANT]
