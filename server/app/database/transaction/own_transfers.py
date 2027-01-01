"""
database/transaction/own_transfers.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Pair a transfer that does not say who was paid with the same money arriving in another of the owner's accounts.

CommBank writes every transfer to another bank as "Transfer to other Bank NetBank". On its own that could be a payment
to anyone. When the same amount in the same currency reaches another account, already marked as the owner's own money,
between DAYS_BEFORE and DAYS_AFTER of it, it is a move between their accounts. Each arrival is used once, nearest in time first.

The window is longer after the transfer than before it: a transfer sent on a public holiday can take days to arrive, while
an arrival dated earlier only happens because CommBank gives the posting date.
"""

from datetime import datetime, timedelta

from database.transaction.ingest.util import matches_any

DAYS_BEFORE = 2
DAYS_AFTER = 5


def _at(timestamp: str) -> datetime:
    return datetime.fromisoformat(timestamp.replace("Z", "+00:00")).replace(tzinfo=None)


def find_pairs(conn) -> list[dict]:
    """Outgoing rows not marked as internal that have a matching arrival. Reads only."""
    from config.general import UNNAMED_TRANSFER_PATTERNS

    # Transfers already paired keep their arrival, so a second transfer of the same amount cannot take it.
    out = [dict(r) for r in conn.execute(
        "SELECT id, source, currency, timestamp, amount, description, is_internal FROM transactions "
        "WHERE amount < 0 AND COALESCE(state, '') NOT IN ('FAILED', 'DECLINED', 'REVERTED') ORDER BY is_internal DESC, timestamp"
    ).fetchall() if matches_any(UNNAMED_TRANSFER_PATTERNS, r["description"])]
    if not any(not o["is_internal"] for o in out):
        return []
    arrivals = [dict(r) for r in conn.execute(
        "SELECT id, source, currency, timestamp, amount FROM transactions WHERE amount > 0 AND is_internal = 1").fetchall()]
    used, pairs = set(), []
    for o in out:
        sent = _at(o["timestamp"])
        near = sorted(
            (abs((_at(a["timestamp"]) - sent).total_seconds()), i) for i, a in enumerate(arrivals)
            if i not in used and a["source"] != o["source"] and a["currency"] == o["currency"]
            and abs(a["amount"] + o["amount"]) < 0.005
            and sent - timedelta(days=DAYS_BEFORE) <= _at(a["timestamp"]) <= sent + timedelta(days=DAYS_AFTER))
        if near:
            used.add(near[0][1])
            if not o["is_internal"]:
                pairs.append(o)
    return pairs


def mark_pairs(conn) -> list[str]:
    """Mark them as internal. Returns the timestamps of the rows changed, so their days can be recalculated."""
    pairs = find_pairs(conn)
    for p in pairs:
        conn.execute("UPDATE transactions SET is_internal = 1 WHERE id = ? AND currency = ? AND source = ?",
                     (p["id"], p["currency"], p["source"]))
    return [p["timestamp"] for p in pairs]
