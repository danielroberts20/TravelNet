"""
database/review/unusual_spend_draft.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
A suggested explanation for each open ``unusual_spend`` card: what the spending was probably for. TravelNet gathers the
records around the day and Trevor's hosted model (``/insights/explain``, feature ``anomaly``, under its switch, cap and
audit) writes a short suggestion. It is only a suggestion: the card shows it as one, and it becomes the owner's note
only if they save it.

Sent: the payments around the date, spend notes (with the named place the owner was at when each was typed), names of
places visited and how often each had been visited before, photo description text, journal entries and
photo comments the owner lets Trevor see, and flights. Never raw locations, photos or documents, and never the owner's
own notes on cards.
"""
import json
import logging
import re
from datetime import date, datetime, timedelta, timezone

from database.review import service
from database.review.queue import table as queue
from database.review.unusual_spend import DOMAIN, KIND
from database.transaction.states import moved_money

logger = logging.getLogger(__name__)

DRAFT_AFTER_DAYS = 7      # photos are described weekly, and what a purchase was for often shows in the days after it
MAX_PER_RUN = 8
MAX_TRIES = 3              # answers Trevor rejects (a number not in the facts) before a card is left without one
MAX_DRAFT_CHARS = 300     # the card's note limit, since a saved suggestion becomes the note
NONE_FOUND = "no explanation found"
BASIS_WORDS = {"P": ("payment", "payments"), "N": ("spend note", "spend notes"), "V": ("place", "places"),
               "F": ("photo", "photos"), "J": ("journal entry", "journal entries"), "T": ("flight", "flights")}
REGULAR_AFTER = 3          # earlier days at a place before it counts as a regular one
_LONG_DIGITS = re.compile(r"\d{6,}")      # account and reference numbers in statement text


def _shift(day: str, n: int) -> str:
    return (date.fromisoformat(day) + timedelta(days=n)).isoformat()


def _clip(text, limit: int) -> str:
    return _LONG_DIGITS.sub("#", " ".join(str(text or "").split()))[:limit]


def _place_at(conn, timestamp: str) -> str | None:
    """The named place the owner was at at this moment, or None."""
    row = conn.execute("""SELECT k.label FROM place_visits_cleaned v JOIN known_places k ON k.id = v.known_place_id
                          WHERE v.arrived_at <= ? AND v.departed_at >= ? AND k.label IS NOT NULL
                          ORDER BY v.arrived_at DESC LIMIT 1""", (timestamp, timestamp)).fetchone()
    return row["label"] if row else None


def _history(conn, place_id: int, day: str) -> str:
    """How familiar a place was on that day, from the visits recorded before it."""
    n = conn.execute("SELECT COUNT(DISTINCT substr(arrived_at, 1, 10)) AS n FROM place_visits_cleaned "
                     "WHERE known_place_id = ? AND substr(arrived_at, 1, 10) < ?", (place_id, day)).fetchone()["n"]
    if not n:
        return "first recorded visit"
    seen = f"visited on {n} earlier day{'' if n == 1 else 's'}"
    return f"a regular place, {seen}" if n >= REGULAR_AFTER else seen


def build_facts(conn, p: dict) -> dict:
    """The facts for one card: the flag, and the records around its date, each under an id the answer can cite."""
    day = p["day"]
    evidence: dict[str, str] = {}

    def add(prefix, rows, text):
        for i, r in enumerate(rows, 1):
            evidence[f"{prefix}{i}"] = text(r)

    def q(sql, *args):
        return conn.execute(sql, args).fetchall()

    marked = {tuple(k) for k in p.get("rows") or []}
    add("P", q(f"""SELECT id, source, currency, substr(timestamp, 1, 10) d, COALESCE(merchant, payee, description) n, category, -amount_gbp g
                   FROM transactions WHERE substr(timestamp, 1, 10) BETWEEN ? AND ? AND is_internal = 0 AND is_interest = 0
                   AND {moved_money()} AND amount_gbp < 0 ORDER BY amount_gbp LIMIT 25""", _shift(day, -1), _shift(day, 1)),
        lambda r: f"payment {r['d']}, {_clip(r['n'], 50)}, {r['category']}, GBP {r['g']:.0f}"
                  + (" [FLAGGED]" if (r["id"], r["source"], r["currency"]) in marked else ""))
    add("N", q("SELECT substr(noted_at, 1, 10) d, noted_at, merchant, description, token_id FROM spend_notes WHERE deleted_at IS NULL AND substr(noted_at, 1, 10) BETWEEN ? AND ?",
               _shift(day, -1), _shift(day, 1)),
        lambda r: f"note typed at payment {r['d']}, {_clip(r['merchant'], 50)}, {_clip(r['description'], 200)}"
                  + (f", typed while at {_clip(at, 60)}" if r["token_id"] != "dashboard" and (at := _place_at(conn, r["noted_at"])) else ""))
    add("V", q("""SELECT substr(v.arrived_at, 1, 10) d, k.id place, k.label, SUM(v.duration_mins) m FROM place_visits_cleaned v
                  JOIN known_places k ON k.id = v.known_place_id
                  WHERE substr(v.arrived_at, 1, 10) BETWEEN ? AND ? AND k.label IS NOT NULL
                  GROUP BY d, k.id ORDER BY d, m DESC LIMIT 15""", _shift(day, -1), _shift(day, 1)),
        lambda r: f"place {r['d']}, {_clip(r['label'], 60)}, {int(r['m'] or 0)} minutes, {_history(conn, r['place'], r['d'])}")
    photos = []
    for n in (-1, 0, 1, 2, 3):
        photos += q("""SELECT local_date d, description, description_occasion o, comment FROM photos_visible
                       WHERE local_date = ? AND description IS NOT NULL ORDER BY taken_at LIMIT 30""", _shift(day, n))
    add("F", photos, lambda r: f"photo {r['d']}, {_clip(r['description'], 200)}"
                               + (f" (occasion: {r['o']})" if r["o"] else "") + (f" (comment: {_clip(r['comment'], 200)})" if r["comment"] else ""))
    add("J", q("SELECT local_date d, text FROM journal_visible WHERE local_date BETWEEN ? AND ? ORDER BY local_date LIMIT 8",
               _shift(day, -2), _shift(day, 4)),
        lambda r: f"journal {r['d']}, {_clip(r['text'], 800)}")
    add("T", q("SELECT substr(departed_at, 1, 10) d, origin_city, destination_city FROM flights WHERE substr(departed_at, 1, 10) BETWEEN ? AND ?",
               _shift(day, -3), _shift(day, 3)),
        lambda r: f"flight {r['d']}, {r['origin_city']} to {r['destination_city']}")

    where = conn.execute("SELECT city, country FROM daily_summary WHERE date = ?", (day,)).fetchone()
    flag = {"spending": f"one payment at {_clip(p['name'], 40)} ({p['category']})" if p["type"] == "payment" else "the day's total",
            "date": day, "amount_gbp": round(p["gbp"]), "usual_gbp": round(p["usual_gbp"]),
            "where": ", ".join(x for x in ((where["city"], where["country"]) if where else ()) if x)}
    return {"flag": flag, "evidence": evidence}


def _basis(reasons: list[dict], evidence: dict) -> str:
    """'2 photos, 1 journal entry': what the suggestion says it rests on, counting only ids that were really sent."""
    cited = {i for r in reasons for i in re.findall(r"[A-Z]\d+", str(r.get("fact", ""))) if i in evidence}
    parts = []
    for prefix, (one, many) in BASIS_WORDS.items():
        n = sum(i.startswith(prefix) for i in cited)
        if n:
            parts.append(f"{n} {one if n == 1 else many}")
    return ", ".join(parts)


def draft_open(conn, post, now: datetime | None = None, limit: int = MAX_PER_RUN) -> dict:
    """Ask for a suggestion for open cards that have none and are old enough. A card answered "no explanation" is not
    asked about again. A paused or failed call leaves the card for the next run."""
    latest = ((now or datetime.now(timezone.utc)) - timedelta(days=DRAFT_AFTER_DAYS)).strftime("%Y-%m-%d")
    rows = conn.execute("SELECT id, ref_key, title, payload FROM review_queue WHERE domain = ? AND kind = ? AND status = 'open' ORDER BY id",
                        (DOMAIN, KIND)).fetchall()
    due = [r for r in rows if (p := json.loads(r["payload"])).get("draft") is None and p["day"] <= latest][:limit]
    out = {"asked": 0, "drafted": 0, "none_found": 0, "failed": 0}
    for r in due:
        payload = json.loads(r["payload"])
        try:
            facts = build_facts(conn, payload)
            out["asked"] += 1
            res = post("anomaly", f"unusual_spend:{r['ref_key']}", facts)
            if res.get("status") == "paused":
                out["paused"] = res.get("reason")
                break
            answer = ((res.get("insight") or {}).get("explanation")) if res.get("status") in ("ok", "cached") else None
            if not answer:
                out["failed"] += 1
                if res.get("status") != "unverified":
                    continue
                payload["draft_tries"] = payload.get("draft_tries", 0) + 1
                if payload["draft_tries"] >= MAX_TRIES:
                    payload["draft"] = {"text": "", "basis": ""}
                queue.refresh(r["id"], r["title"], payload, conn)
                conn.commit()
                continue
            text = answer["summary"].strip()
            if text.lower().startswith(NONE_FOUND):
                payload["draft"] = {"text": "", "basis": ""}
                out["none_found"] += 1
            else:
                payload["draft"] = {"text": text[:MAX_DRAFT_CHARS], "basis": _basis(answer.get("reasons") or [], facts["evidence"]),
                                    "model": (res.get("insight") or {}).get("model")}
                out["drafted"] += 1
            queue.refresh(r["id"], r["title"], payload, conn)
            conn.commit()
            service.annotate(conn, r["id"])
        except Exception:
            out["failed"] += 1
            logger.warning("Could not draft an explanation for review item %s", r["id"], exc_info=True)
    return out
