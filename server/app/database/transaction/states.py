"""
database/transaction/states.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Which transaction rows moved no money. A bank statement still lists a failed or reversed payment, so every spending
total must leave these rows out.
"""

NOT_SPENT = ("FAILED", "DECLINED", "REVERTED")


def moved_money(alias: str = "") -> str:
    """SQL condition that is true for a row whose money actually moved."""
    column = f"{alias}.state" if alias else "state"
    states = ", ".join(f"'{s}'" for s in NOT_SPENT)
    return f"COALESCE({column}, '') NOT IN ({states})"


def mark_reversed_holds(conn, ids) -> int:
    """Mark Wise card holds that were released. Such a hold is a debit and an equal credit under one card id, so every
    currency under that id nets to zero. Both rows become REVERTED. Returns how many rows changed."""
    changed = 0
    for card in {i.split("#")[0] for i in ids if i.startswith("CARD-")}:
        where, args = "(id = ? OR id LIKE ?)", (card, card + "#%")
        rows = conn.execute(f"SELECT currency, amount FROM transactions WHERE {where}", args).fetchall()
        totals: dict[str, float] = {}
        for currency, amount in rows:
            totals[currency] = totals.get(currency, 0.0) + amount
        both_ways = any(a > 0 for _, a in rows) and any(a < 0 for _, a in rows)
        if both_ways and all(abs(t) < 0.005 for t in totals.values()):
            changed += conn.execute(
                f"UPDATE transactions SET state = 'REVERTED' WHERE {where} AND COALESCE(state, '') != 'REVERTED'",
                args).rowcount
    return changed
