"""
banking/reconcile.py
~~~~~~~~~~~~~~~~~~~~
Compare what a bank API reports with what the manual statement uploads reported, for one account.

Identity stays with the cutover date (banking/cutover.py): the API owns each row from start_date. This is an audit
layer on top. It never changes a transaction; it pairs rows from the two sources and says where they disagree.

Flag types (all go to the review queue as kind ``txn_mismatch``, with the type in the payload):

  missing_in_manual   the API has a row the statement does not
  missing_in_api      the statement has a row the API does not
  amount_mismatch     paired on date and merchant, but the amounts differ (a fee is the usual reason)
  date_mismatch       same amount, dates more than DATE_TOL_DAYS apart, up to MAX_DATE_GAP_DAYS
  weak_match          amount and date both off a little but the merchant names agree

A pair with the same amount, dates one day apart at most, is simply matched and not reported.
"""

from dataclasses import dataclass, field
from datetime import date

from database.transaction.similarity import merchant_text, name_score

AMOUNT_EXACT = 0.005
AMOUNT_PCT = 0.03          # an amount_mismatch or weak_match may differ by this fraction
AMOUNT_ABS = 0.05
DATE_TOL_DAYS = 1          # a match may be this many days apart without being a flag
MAX_DATE_GAP_DAYS = 5      # beyond this two rows are not paired at all
NAME_MIN = 0.5
WEAK_NAME_MIN = 0.7

FLAG_TYPES = ("missing_in_manual", "missing_in_api", "amount_mismatch", "date_mismatch", "weak_match")


@dataclass
class Flag:
    type: str
    api: dict | None = None
    manual: dict | None = None

    @property
    def ref_key(self) -> str:
        row = self.api or self.manual
        return f"{self.type}|{row['id']}|{row['source']}|{row['currency']}"

    @property
    def title(self) -> str:
        row = self.api or self.manual
        label = self.type.replace("_", " ")
        return f"{label}: {row.get('timestamp', '')[:10]} {row.get('amount')} {row.get('currency')}"

    def payload(self) -> dict:
        def brief(r):
            return None if r is None else {k: r.get(k) for k in ("id", "source", "timestamp", "amount", "currency", "description", "merchant")}
        return {"type": self.type, "api": brief(self.api), "manual": brief(self.manual)}


@dataclass
class Result:
    matched: int = 0
    flags: list[Flag] = field(default_factory=list)

    def counts(self) -> dict:
        out = {t: 0 for t in FLAG_TYPES}
        for f in self.flags:
            out[f.type] += 1
        out["matched"] = self.matched
        return out


def _day(row: dict) -> date:
    return date.fromisoformat(str(row["timestamp"])[:10])


def _same_sign(a: float, b: float) -> bool:
    return (a < 0) == (b < 0)


def _amount_gap(api: dict, manual: dict) -> float:
    """Absolute amount difference. A manual row's fee counts: a statement may list the amount without its fee."""
    a, m = abs(api["amount"]), abs(manual["amount"])
    fee = abs(manual.get("fees") or 0.0)
    return min(abs(a - m), abs(a - (m + fee)))


def _amount_close(gap: float, amount: float) -> bool:
    return gap <= max(AMOUNT_ABS, AMOUNT_PCT * abs(amount))


def _classify(api: dict, manual: dict) -> tuple[str | None, tuple]:
    """(flag type or 'match' or None for not a pair, sort key; smaller is a better pair)."""
    if not _same_sign(api["amount"], manual["amount"]):
        return None, ()
    days = abs((_day(api) - _day(manual)).days)
    if days > MAX_DATE_GAP_DAYS:
        return None, ()
    gap = _amount_gap(api, manual)
    name = name_score(merchant_text(api), merchant_text(manual))
    key = (days, gap, -name)
    if gap <= AMOUNT_EXACT:
        return ("match" if days <= DATE_TOL_DAYS else "date_mismatch"), key
    if not _amount_close(gap, api["amount"]):
        return None, ()
    if days <= DATE_TOL_DAYS and name >= NAME_MIN:
        return "amount_mismatch", key
    if name >= WEAK_NAME_MIN:
        return "weak_match", key
    return None, ()


def reconcile(api_rows: list[dict], manual_rows: list[dict]) -> Result:
    """Pair rows greedily, best pairs first, each row used once. Pure: no database access."""
    candidates = []
    for i, a in enumerate(api_rows):
        for j, m in enumerate(manual_rows):
            kind, key = _classify(a, m)
            if kind:
                rank = 0 if kind == "match" else 1
                candidates.append((rank, key, i, j, kind))
    candidates.sort()
    used_a, used_m, result = set(), set(), Result()
    for _rank, _key, i, j, kind in candidates:
        if i in used_a or j in used_m:
            continue
        used_a.add(i)
        used_m.add(j)
        if kind == "match":
            result.matched += 1
        else:
            result.flags.append(Flag(kind, api_rows[i], manual_rows[j]))
    result.flags += [Flag("missing_in_manual", api=a) for i, a in enumerate(api_rows) if i not in used_a]
    result.flags += [Flag("missing_in_api", manual=m) for j, m in enumerate(manual_rows) if j not in used_m]
    return result


# --- database side --------------------------------------------------------------------------------------------------

def load_sides(conn, account: dict, start: str, end: str) -> tuple[list[dict], list[dict]]:
    """(api rows, manual rows) for one bank_accounts row between two ISO dates, inclusive.

    API rows: the staging table for a shadow account, or the API-written rows of `transactions` for a live one.
    Manual rows: upload-written rows of `transactions` (no provider), plus rows diverted after the cutover.
    """
    src, cur = account["source_label"], account["currency"].upper()
    window = "timestamp >= ? AND timestamp <= ?"
    lo, hi = start, end + "T23:59:59Z"
    where = f"source = ? AND currency = ? AND {window}"
    span = (src, cur, lo, hi)
    if account["mode"] == "live":
        api = conn.execute(f"SELECT * FROM transactions WHERE provider IS NOT NULL AND {where}", span).fetchall()
    else:       # staging rows carry the provider's own source tag, so match on the account instead
        api = conn.execute(f"SELECT * FROM transactions_staging WHERE bank_account_id = ? AND {window}",
                           (account["id"], lo, hi)).fetchall()
    api = [dict(r) for r in api]
    manual = [dict(r) for r in conn.execute(f"SELECT * FROM transactions WHERE provider IS NULL AND {where}", span).fetchall()]
    try:
        manual += [dict(r) for r in conn.execute(f"SELECT * FROM transactions_manual WHERE {where}", span).fetchall()]
    except Exception:       # a database from before transactions_manual existed
        pass
    return api, manual


def raise_flags(result: Result, conn=None) -> int:
    """Add each flag to the shared review queue. Returns how many were new (closed items are never re-raised)."""
    from database.review.queue import table as review_queue

    added = 0
    for f in result.flags:
        if review_queue.add("finance", "txn_mismatch", f.ref_key, f.title, f.payload(), conn=conn) is not None:
            added += 1
    return added


def reconcile_accounts(conn, window_days: int) -> list[dict]:
    """Reconcile every shadow or live account that has a source_label; raise new flags. One report dict per account.

    The window ends MAX_DATE_GAP_DAYS before the newest manual row of the account's source (a pair near the edge may
    have its other half just outside), and starts at the account's start_date, or window_days earlier at the latest.
    """
    from datetime import timedelta

    accounts = conn.execute(
        "SELECT * FROM bank_accounts WHERE mode IN ('shadow', 'live') AND source_label IS NOT NULL AND sandbox = 0"
    ).fetchall()
    reports = []
    for acct in map(dict, accounts):
        src, cur = acct["source_label"], acct["currency"].upper()
        newest = conn.execute(
            "SELECT MAX(substr(timestamp, 1, 10)) FROM transactions WHERE provider IS NULL AND source = ? AND currency = ?",
            (src, cur)).fetchone()[0]
        try:
            manual_newest = conn.execute(
                "SELECT MAX(substr(timestamp, 1, 10)) FROM transactions_manual WHERE source = ? AND currency = ?",
                (src, cur)).fetchone()[0]
        except Exception:
            manual_newest = None
        newest = max(filter(None, (newest, manual_newest)), default=None)
        if not newest:
            continue
        end = date.fromisoformat(newest) - timedelta(days=MAX_DATE_GAP_DAYS)
        start = end - timedelta(days=window_days)
        if acct.get("start_date"):
            start = max(start, date.fromisoformat(acct["start_date"]) - timedelta(days=MAX_DATE_GAP_DAYS))
        if start >= end:
            continue
        api, manual = load_sides(conn, acct, start.isoformat(), end.isoformat())
        result = reconcile(api, manual)
        reports.append({"account_id": acct["id"], "api_rows": len(api), "manual_rows": len(manual),
                        "matched": result.matched, "flagged": len(result.flags), "new_flags": raise_flags(result, conn)})
    conn.commit()
    return reports
