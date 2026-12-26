"""
database/review/health_scan.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Finders that raise Health review items (domain ``health``) into the shared review queue.

    hr_spike        a recent heart-rate sample outside what a living person produces (a maximum above 220 bpm, a
                    minimum below 30, or an average outside 30 to 200): usually a bad sensor reading.
    sleep_overlap   one night with overlapping asleep-stage records (two sources, or a re-import), so sleep time
                    would be counted twice. One item per night, not per pair. A night is the UTC date the earlier record starts,
                    so one that crosses midnight UTC can show as two items.

    low_sleep       a short night, or one the watch stopped recording (database/review/low_sleep.py). One item per
                    local date, over all history.
    health_spot_check
                    now and then, one metric on one day to compare with Apple Health by eye
                    (database/review/health_spot_check.py).

Each finder is idempotent: an item is identified by its ref_key, so a second scan never duplicates one, and an item the
owner dismissed is never raised again. ``scan`` runs them all. It is called from the Check Health Gaps flow and from the
Health hub's "Scan now" button (POST /upload/review-queue/scan/health).
"""

import logging
from datetime import datetime, timedelta, timezone

from database.connection import get_conn
from database.review import health_spot_check, low_sleep
from database.review.queue import table as queue

logger = logging.getLogger(__name__)

HR_DAYS = 7
HR_MAX_BPM = 220
HR_MIN_BPM = 30
HR_AVG_MAX_BPM = 200
SLEEP_DAYS = 14
SLEEP_MIN_OVERLAP_MIN = 30      # less than this is two stages touching, not a duplicate
MAX_ITEMS = 50                  # per finder per scan, so one bad import cannot flood the queue


def _iso(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def _table_exists(conn, name: str) -> bool:
    return conn.execute("SELECT 1 FROM sqlite_master WHERE name = ?", (name,)).fetchone() is not None


def scan_hr_spikes(conn, now: datetime | None = None, days: int = HR_DAYS) -> dict:
    if not _table_exists(conn, "health_heart_rate"):
        return {"raised": 0}
    now = now or datetime.now(timezone.utc)
    rows = conn.execute(
        """
        SELECT id, timestamp, min_bpm, avg_bpm, max_bpm, source FROM health_heart_rate
        WHERE timestamp >= ?
          AND (max_bpm > ? OR min_bpm < ? OR avg_bpm > ? OR avg_bpm < ?)
        ORDER BY timestamp DESC LIMIT ?
        """,
        (_iso(now - timedelta(days=days)), HR_MAX_BPM, HR_MIN_BPM, HR_AVG_MAX_BPM, HR_MIN_BPM, MAX_ITEMS),
    ).fetchall()
    raised = 0
    for r in rows:
        low, high = r["min_bpm"], r["max_bpm"]
        what = f"{high:.0f} bpm high" if high is not None and high > HR_MAX_BPM else \
               f"{low:.0f} bpm low" if low is not None and low < HR_MIN_BPM else f"{r['avg_bpm']:.0f} bpm average"
        item = queue.add(
            "health", "hr_spike", str(r["id"]), f"Implausible heart rate: {what}",
            {"id": r["id"], "timestamp": r["timestamp"], "min_bpm": low, "avg_bpm": r["avg_bpm"], "max_bpm": high,
             "source": r["source"]},
            conn=conn,
        )
        raised += item is not None
    return {"raised": raised}


def scan_sleep_overlaps(conn, now: datetime | None = None, days: int = SLEEP_DAYS) -> dict:
    if not _table_exists(conn, "health_sleep"):
        return {"raised": 0}
    now = now or datetime.now(timezone.utc)
    rows = conn.execute(
        """
        SELECT date(a.start_ts) AS night, COUNT(*) AS pairs,
               SUM((julianday(MIN(a.end_ts, b.end_ts)) - julianday(MAX(a.start_ts, b.start_ts))) * 1440.0) AS minutes,
               GROUP_CONCAT(DISTINCT COALESCE(a.source, '')) AS sa, GROUP_CONCAT(DISTINCT COALESCE(b.source, '')) AS sb
        FROM health_sleep a
        JOIN health_sleep b ON a.id < b.id AND a.start_ts < b.end_ts AND b.start_ts < a.end_ts
        WHERE a.start_ts >= ? AND a.stage != 'Awake' AND b.stage != 'Awake'
        GROUP BY night HAVING minutes >= ?
        ORDER BY night DESC LIMIT ?
        """,
        (_iso(now - timedelta(days=days)), SLEEP_MIN_OVERLAP_MIN, MAX_ITEMS),
    ).fetchall()
    raised = 0
    for r in rows:
        minutes = round(r["minutes"])
        sources = sorted({s for s in f"{r['sa']},{r['sb']}".split(",") if s})
        item = queue.add(
            "health", "sleep_overlap", r["night"], f"Overlapping sleep records on {r['night']} ({minutes} min)",
            {"night": r["night"], "overlaps": r["pairs"], "minutes": minutes, "sources": sources},
            conn=conn,
        )
        raised += item is not None
        if item is not None:
            _explain(conn, item)
    return {"raised": raised}


def _explain(conn, item_id: int) -> None:
    """Give a newly raised sleep-overlap item its explanation now, so it shows in the list without a backfill. A failure
    here never fails the scan: the item is simply explained the first time it is opened."""
    try:
        from database.review import service
        service.annotate(conn, item_id)
    except Exception:
        logger.warning("Could not explain review item %s", item_id, exc_info=True)


def scan(conn=None) -> dict:
    """Run every Health finder. Safe to call as often as you like."""
    def run(c):
        return {"hr_spikes": scan_hr_spikes(c), "sleep_overlaps": scan_sleep_overlaps(c), "low_sleep": low_sleep.scan(c),
                "spot_check": health_spot_check.scan(c)}

    if conn is not None:
        return run(conn)
    with get_conn() as c:
        return run(c)
