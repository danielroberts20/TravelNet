"""
database/transaction/visits.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
One card payment that Wise books as more than one row.

A tip arrives as a second, later charge, and a payment can be split across two currency balances. Every part carries the
same card id (the later or earlier parts as ``CARD-n#<timestamp>``) and the same description, which states the total:
``Card transaction of 27.00 USD issued by ...``. For matching by amount the parts are one **visit** at that total; a tip
judged alone looks like a tiny purchase (2026-12-22: a $6 tip became the "usual amount" for a bar).

Rows are never changed or merged here; spend totals keep counting each row.
"""

import re

_CARD_TOTAL = re.compile(r"^Card transaction of ([\d,]+(?:\.\d+)?) ([A-Z]{3}) issued by ")


def group_key(row) -> tuple[str, str] | None:
    """(card id, description) for a row that can be part of a split card payment, else None."""
    tx_id, description = str(row["id"]), row["description"] or ""
    if not tx_id.startswith("CARD-") or row["amount"] >= 0 or not _CARD_TOTAL.match(description):
        return None
    return tx_id.split("#", 1)[0], description


def mark_visits(rows: list[dict]) -> list[dict]:
    """Give every row ``visit`` (shared by the parts of one payment), ``visit_amount`` and ``visit_currency``.

    A payment booked as one row is its own visit, at its own amount and currency.
    """
    groups: dict[tuple[str, str], list[dict]] = {}
    for r in rows:
        r["visit"] = f"{r['id']}|{r['source']}|{r['currency']}"
        r["visit_amount"], r["visit_currency"] = r["amount"], r["currency"]
        key = group_key(r)
        if key:
            groups.setdefault(key, []).append(r)
    for (card_id, description), parts in groups.items():
        if len(parts) < 2:
            continue
        total, currency = _CARD_TOTAL.match(description).groups()
        for r in parts:
            r["visit"], r["visit_amount"], r["visit_currency"] = card_id, -float(total.replace(",", "")), currency
    return rows


def representatives(rows) -> list[dict]:
    """One row per visit: one the owner reviewed if any, else the largest part in the visit's own currency."""
    best: dict[str, tuple] = {}
    for r in rows:
        rank = (bool(r.get("reviewed")), r["currency"] == r["visit_currency"], abs(r["amount"]))
        if r["visit"] not in best or rank > best[r["visit"]][0]:
            best[r["visit"]] = (rank, r)
    return [r for _, r in best.values()]
