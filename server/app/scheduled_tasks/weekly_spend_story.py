"""
Weekly spend story. Scheduled: Mondays 07:40 UTC.

Builds FACTS about the latest seven days of spending that exist (the window ends at the newest transaction, and the facts say
how old that is, because bank data arrives by upload and can lag), compares them with the four weeks before, flags unusual
days, and works out a month pace. Trevor narrates; every number it writes must be in the facts. Nothing is written to travel.db.
Skipped, with no model call, while the master switch or the finance toggle is off.
"""
import calendar
import logging
from datetime import date, datetime, timedelta, timezone

from prefect import flow, get_run_logger

from database.connection import get_conn
from database.transaction.states import moved_money
from notifications import log_on_success, notify_on_completion
from scheduled_tasks.job_logging import logger_or_fallback
from scheduled_tasks.trevor_client import feature_on, post_explain

logger = logging.getLogger(__name__)

SPEND = ("t.is_internal = 0 AND t.amount_gbp < 0 AND COALESCE(t.category, '') NOT IN ('Transfers', 'Income') AND "
         + moved_money("t"))
STALE_PACE_DAYS = 3        # the month pace is only offered when the data is this fresh


def _gbp(conn, where: str, args: tuple) -> float:
    r = conn.execute(f"SELECT COALESCE(-SUM(t.amount_gbp), 0) FROM transactions t WHERE {SPEND} AND {where}", args).fetchone()
    return round(r[0], 2)


def build_facts(conn, today: date) -> dict | None:
    last = conn.execute("SELECT MAX(substr(timestamp, 1, 10)) FROM transactions").fetchone()[0]
    if not last:
        return None
    end = date.fromisoformat(last)
    start = end - timedelta(days=6)
    prev_start = start - timedelta(days=28)
    s, e, ps = start.isoformat(), end.isoformat(), prev_start.isoformat()
    day = "substr(t.timestamp, 1, 10)"
    week_total = _gbp(conn, f"{day} BETWEEN ? AND ?", (s, e))
    prev_total = _gbp(conn, f"{day} >= ? AND {day} < ?", (ps, s))
    facts = {
        "week": {"from": s, "to": e},
        "data_age_days": (today - end).days,
        "spent_gbp": week_total,
        "previous_4_weeks_avg_gbp": round(prev_total / 4, 2),
        "by_country": [dict(r) for r in conn.execute(
            f"SELECT COALESCE(p.country, 'unknown') AS country, ROUND(-SUM(t.amount_gbp), 2) AS gbp, COUNT(*) AS transactions "
            f"FROM transactions t LEFT JOIN places p ON p.id = t.place_id WHERE {SPEND} AND {day} BETWEEN ? AND ? "
            f"GROUP BY 1 ORDER BY gbp DESC LIMIT 5", (s, e)).fetchall()],
        "top_categories": [dict(r) for r in conn.execute(
            f"SELECT t.category AS category, ROUND(-SUM(t.amount_gbp), 2) AS gbp FROM transactions t WHERE {SPEND} AND {day} BETWEEN ? AND ? "
            f"GROUP BY 1 ORDER BY gbp DESC LIMIT 4", (s, e)).fetchall()],
        "biggest": [dict(r) for r in conn.execute(
            f"SELECT COALESCE(NULLIF(t.merchant, ''), NULLIF(t.description, ''), 'unknown') AS merchant, ROUND(-t.amount_gbp, 2) AS gbp, "
            f"{day} AS date FROM transactions t WHERE {SPEND} AND {day} BETWEEN ? AND ? ORDER BY t.amount_gbp LIMIT 3", (s, e)).fetchall()],
    }
    daily_avg = round(prev_total / 28, 2)
    unusual = []
    for r in conn.execute(f"SELECT {day} AS d, -SUM(t.amount_gbp) AS gbp FROM transactions t WHERE {SPEND} AND {day} BETWEEN ? AND ? GROUP BY 1", (s, e)):
        if daily_avg > 0 and r["gbp"] > 2 * daily_avg and r["gbp"] >= 20:
            unusual.append({"date": r["d"], "gbp": round(r["gbp"], 2), "daily_avg_gbp": daily_avg})
    facts["unusual_days"] = unusual[:3]
    if facts["data_age_days"] <= STALE_PACE_DAYS:
        first = end.replace(day=1)
        elapsed = (end - first).days + 1
        so_far = _gbp(conn, f"{day} BETWEEN ? AND ?", (first.isoformat(), e))
        dim = calendar.monthrange(end.year, end.month)[1]
        facts["month_pace"] = {"month_to_date_gbp": so_far, "days_elapsed": elapsed, "days_in_month": dim,
                               "projected_month_gbp": round(so_far / elapsed * dim, 2)}
    return facts


def run_spend_story(today: date | None = None, post=post_explain) -> dict:
    if not feature_on("finance"):
        return {"status": "skipped", "reason": "the master switch or the finance toggle is off"}
    today = today or datetime.now(timezone.utc).date()
    with get_conn(read_only=True) as conn:
        facts = build_facts(conn, today)
    if facts is None:
        return {"status": "skipped", "reason": "no transactions"}
    out = post_explain_story(post, facts)
    return {"status": out.get("status"), "week_to": facts["week"]["to"], "data_age_days": facts["data_age_days"]}


def post_explain_story(post, facts: dict) -> dict:
    return post("finance", f"weekly:{facts['week']['to']}", facts)


@flow(name="Weekly Spend Story", on_failure=[notify_on_completion], on_crashed=[notify_on_completion],
      on_completion=[log_on_success], retries=1, retry_delay_seconds=300)
def weekly_spend_story_flow():
    result = run_spend_story()
    logger_or_fallback(get_run_logger, __name__).info("weekly spend story: %s", result)
    return result


if __name__ == "__main__":
    weekly_spend_story_flow()
