"""
database/review/digest.py
~~~~~~~~~~~~~~~~~~~~~~~~~
What the daily review push says, and which newly raised items deserve an immediate one.

The daily digest (``review-digest`` flow, 05:55 UTC, after the 05:40 reconcile run) counts what was raised in the last day
and is still open, what rules handled, and how many are open now. A new finance item with at least ``REVIEW_ALERT_GBP``
at stake is pushed at once, by the reconcile run, instead of waiting for the digest.
"""

from datetime import datetime, timedelta, timezone

from database.review import rules


def _iso(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


# Unusual-spend items wait on the review card: they never count towards the push.
def daily(conn, hours: int = 24, now: datetime | None = None) -> dict:
    """The numbers for the daily push. ``new`` counts items raised in the window that are still open (an item a rule
    handled is counted under ``handled``, not as something for the owner to look at)."""
    since = _iso((now or datetime.now(timezone.utc)) - timedelta(hours=hours))
    by_domain = {r["domain"]: r["n"] for r in conn.execute(
        "SELECT domain, COUNT(*) AS n FROM review_queue WHERE created_at >= ? AND status = 'open' AND kind != 'unusual_spend' "
        "GROUP BY domain ORDER BY n DESC", (since,)).fetchall()}
    new = sum(by_domain.values())
    open_now = conn.execute("SELECT COUNT(*) FROM review_queue WHERE status = 'open' AND snoozed_until IS NULL").fetchone()[0]
    handled = rules.digest(conn, max(1, round(hours / 24)))["total"]
    parts = []
    if new:
        parts.append(f"{new} new: " + ", ".join(f"{n} {d}" for d, n in by_domain.items()))
    if handled:
        parts.append(f"rules handled {handled}")
    if parts:
        parts.append(f"{open_now} open")
    return {"hours": hours, "new": new, "by_domain": by_domain, "handled": handled, "open": open_now, "body": " · ".join(parts)}


def large_new(conn, since: str, threshold: float) -> list[dict]:
    """Finance items raised since ``since`` that are still open and have ``threshold`` or more at stake, biggest first.
    A threshold of 0 or less turns the immediate push off."""
    if threshold is None or threshold <= 0:
        return []
    rows = conn.execute(
        "SELECT id, severity, explanation, title FROM review_queue WHERE domain = 'finance' AND status = 'open' "
        "AND created_at >= ? AND severity >= ? ORDER BY severity DESC", (since, float(threshold))).fetchall()
    import json
    return [{"id": r["id"], "severity": r["severity"],
             "headline": (json.loads(r["explanation"]) if r["explanation"] else {}).get("headline") or r["title"]} for r in rows]
