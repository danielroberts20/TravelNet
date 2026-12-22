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

When both rows are transfers that name the other party and the names differ, they are never a pair, however well the
amount and date agree (several people paying the same share is common). Pairs whose names agree are taken first.
"""

import json
import re
import unicodedata
from dataclasses import dataclass, field
from datetime import date, datetime, timezone

from database.transaction.similarity import merchant_text, name_score
from database.transaction.states import NOT_SPENT

AMOUNT_EXACT = 0.005
AMOUNT_PCT = 0.03          # an amount_mismatch or weak_match may differ by this fraction
AMOUNT_ABS = 0.05
CONVERSION_PCT = 0.01      # a currency conversion may differ by this fraction (the fee is folded in one side)
DATE_TOL_DAYS = 1          # a match may be this many days apart without being a flag
MAX_DATE_GAP_DAYS = 5      # beyond this two rows are not paired at all
NAME_MIN = 0.5
WEAK_NAME_MIN = 0.7
ID_GBP_PCT = 0.05          # GBP totals of one statement id may differ by this fraction (each side converts at its own rate)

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
    matched_by_id: int = 0          # of `matched`, how many were paired on the bank's own statement id
    flags: list[Flag] = field(default_factory=list)

    def counts(self) -> dict:
        out = {t: 0 for t in FLAG_TYPES}
        for f in self.flags:
            out[f.type] += 1
        out["matched"] = self.matched
        out["matched_by_id"] = self.matched_by_id
        return out


_CHARGE = re.compile(r"of ([\d,]+\.\d{2}) ([A-Z]{3})")


def _charged(row: dict) -> tuple[float, str] | None:
    """The full card charge a Wise description states ("Card transaction of 10.00 USD ..."), if any."""
    m = _CHARGE.search(row.get("description") or "")
    return (float(m.group(1).replace(",", "")), m.group(2)) if m else None


def statement_id(row: dict) -> str | None:
    """The statement id inside a Wise API id (`<balance>.<STATEMENT-ID>` with or without `.<ts>`), which is also the id
    of the same row in the manual Wise statement. None for any other id shape."""
    up = row.get("upstream_id")
    if not up and row.get("raw"):
        try:
            up = json.loads(row["raw"]).get("upstream_transaction_id")
        except (TypeError, ValueError, AttributeError):
            up = None
    parts = str(up or "").split(".")
    return parts[1] if len(parts) in (2, 3) and parts[0].isdigit() and parts[1] else None


_FEE = re.compile(r"\(fee: ([\d,]+\.\d{2}) ([A-Z]{3})\)")


def _stated_fee(row: dict) -> float | None:
    """The fee a Wise API description names ("... (fee: 0.93 AUD)") when it is in the row's own currency."""
    m = _FEE.search(row.get("description") or "")
    return float(m.group(1).replace(",", "")) if m and m.group(2) == row.get("currency") else None


def _pair_exact(api_rows, manual_rows, by_id, used_a, used_m, result) -> None:
    """Pair rows that share a statement id and agree on the amount, one to one, before any grouping. A tipped card
    payment is two rows under one id on both sides, and one API row must not take both statement rows. After the equal
    amounts, pair a transfer whose API row leaves out the fee that the statement row includes."""
    for with_fee in (False, True):
        for i, a in enumerate(api_rows):
            key = statement_id(a)
            if i in used_a or not key:
                continue
            fee = _stated_fee(a) if with_fee else 0.0
            if fee is None:
                continue
            for j in by_id.get(key, []):
                m = manual_rows[j]
                if (j not in used_m and m["currency"] == a["currency"] and _same_sign(a["amount"], m["amount"])
                        and abs(abs(a["amount"]) + fee - abs(m["amount"])) <= AMOUNT_EXACT):
                    used_a.add(i)
                    used_m.add(j)
                    result.matched += 1
                    result.matched_by_id += 1
                    break


def _day(row: dict) -> date:
    return date.fromisoformat(str(row["timestamp"])[:10])


def _same_sign(a: float, b: float) -> bool:
    return (a < 0) == (b < 0)


def _amount_gap(api: dict, manual: dict) -> float:
    """Absolute amount difference. A manual row's fee counts: a statement may list the amount without its fee."""
    a, m = abs(api["amount"]), abs(manual["amount"])
    fee = abs(manual.get("fees") or 0.0)
    return min(abs(a - m), abs(a - (m + fee)))


def _is_conversion(row: dict) -> bool:
    return (row.get("description") or "").startswith(("Converted ", "Exchanged "))


def _statement_omits(row: dict) -> bool:
    """API-only rows the bank statement never lists: a Wise fee row (the statement folds it into its parent payment) and
    interest or asset service-fee lines (the importer skips the same ones)."""
    key = statement_id(row) or ""
    desc = (row.get("description") or "").lower()
    return key.startswith("FEE-") or desc.startswith("wise charges for") or "interest" in desc or "service fee" in desc


def _amount_close(gap: float, amount: float) -> bool:
    return gap <= max(AMOUNT_ABS, AMOUNT_PCT * abs(amount))


_PARTY = re.compile(r"^(?:transfer (?:from|to)|payment from|received money from|sent money to|from|to) "
                    r"(.+?)(?: with reference\b.*| \(fee:.*)?$", re.IGNORECASE)
_TITLES = {"mr", "mrs", "ms", "miss", "dr"}


def _party(row: dict) -> list[str]:
    """The words of the name on a row worded as a transfer, else []. A bank API row often states the full name in its
    `counterparty` field while the description shortens it, so that field wins."""
    found = _PARTY.match((row.get("description") or "").strip())
    if not found:
        return []
    name = found.group(1)
    if row.get("raw"):
        try:
            name = json.loads(row["raw"]).get("counterparty") or name
        except (TypeError, ValueError, AttributeError):
            pass
    plain = "".join(c for c in unicodedata.normalize("NFKD", name.lower()) if not unicodedata.combining(c))
    return [w for w in re.findall(r"[^\W\d_]+", plain) if w not in _TITLES]


def _same_party(api: dict, manual: dict) -> bool | None:
    """Whether two transfer rows name the same party; None when either names nobody. Every word of the shorter name
    must be in the longer one, so dropped middle names and initials still agree."""
    a, b = _party(api), _party(manual)
    if not a or not b:
        return None
    short, long = sorted((a, b), key=len)
    return all(any(w == x or (len(w) == 1 and x.startswith(w)) or (len(x) == 1 and w.startswith(x)) for x in long)
               for w in short)


def _classify(api: dict, manual: dict) -> tuple[str | None, tuple]:
    """(flag type or 'match' or None for not a pair, sort key; smaller is a better pair).
    The key starts with 0 for a pair whose names agree, so those are taken before pairs that only share an amount."""
    if not _same_sign(api["amount"], manual["amount"]):
        return None, ()
    days = abs((_day(api) - _day(manual)).days)
    if days > MAX_DATE_GAP_DAYS:
        return None, ()
    same = _same_party(api, manual)
    if same is False:
        return None, ()
    gap = _amount_gap(api, manual)
    name = 1.0 if same else name_score(merchant_text(api), merchant_text(manual))
    key = (0 if same else 1, days > DATE_TOL_DAYS, -name, days, gap)
    if gap <= AMOUNT_EXACT:
        return ("match" if days <= DATE_TOL_DAYS else "date_mismatch"), key
    if days <= DATE_TOL_DAYS and _is_conversion(api) and _is_conversion(manual) and gap <= CONVERSION_PCT * abs(api["amount"]):
        return "match", key
    if not _amount_close(gap, api["amount"]):
        return None, ()
    if days <= DATE_TOL_DAYS and name >= NAME_MIN:
        return "amount_mismatch", key
    if name >= WEAK_NAME_MIN:
        return "weak_match", key
    return None, ()


def reconcile(api_rows: list[dict], manual_rows: list[dict]) -> Result:
    """Pair rows greedily, best pairs first, each row used once. Pure: no database access."""
    used_a, used_m, result = set(), set(), Result()

    # Pass 0: the bank's own id. A Wise card payment has one statement id across balances, so pair on it whatever the
    # currency. A fee row names its parent payment in its id, and the statement folds the fee into the parent row.
    by_id: dict[str, list[int]] = {}
    for j, m in enumerate(manual_rows):
        by_id.setdefault(m["id"].split("#", 1)[0], []).append(j)    # `<id>#<ts>` = another part of the same Wise payment
    _pair_exact(api_rows, manual_rows, by_id, used_a, used_m, result)
    for i, a in enumerate(api_rows):
        key = statement_id(a)
        if i in used_a or not key:
            continue
        if key.startswith("FEE-"):
            if key[4:] in by_id:
                used_a.add(i)
                result.matched += 1
                result.matched_by_id += 1
            continue
        options = [j for j in by_id.get(key, []) if j not in used_m]
        if not options:
            continue
        # One payment can be split across balances (each with the same statement id), so compare the GBP totals first.
        total = [manual_rows[j].get("amount_gbp") for j in options]
        if a.get("amount_gbp") is not None and None not in total:
            gap = abs(abs(a["amount_gbp"]) - abs(sum(total)))
            if gap <= max(AMOUNT_ABS, ID_GBP_PCT * abs(a["amount_gbp"])):
                used_a.add(i)
                used_m.update(options)
                result.matched += 1
                result.matched_by_id += 1
                continue
        same = [j for j in options if manual_rows[j]["currency"] == a["currency"]]
        # A card payment can be paid from two balances. The statement lists the leg paid from this balance and the API
        # the rest, and the two legs add up to the charge the description states. Then they are consistent.
        charge = _charged(a)
        if same and charge and charge[1] == a["currency"]:
            legs = abs(a["amount"]) + sum(abs(manual_rows[j]["amount"]) for j in same)
            if abs(legs - charge[0]) <= max(AMOUNT_ABS, 0.01 * charge[0]):
                used_a.add(i)
                used_m.update(same)
                result.matched += 1
                result.matched_by_id += 1
                continue
        j = min(same or options, key=lambda j: _amount_gap(a, manual_rows[j]))
        used_a.add(i)
        used_m.add(j)
        if same and not _amount_close(_amount_gap(a, manual_rows[j]), a["amount"]):
            result.flags.append(Flag("amount_mismatch", a, manual_rows[j]))
        else:
            result.matched += 1
            result.matched_by_id += 1

    candidates = []
    for i, a in enumerate(api_rows):
        if i in used_a:
            continue
        for j, m in enumerate(manual_rows):
            if j in used_m:
                continue
            kind, key = _classify(a, m)
            if kind:
                rank = 0 if kind == "match" else 1
                candidates.append((key[0], rank, key, i, j, kind))
    candidates.sort()
    for _named, _rank, _key, i, j, kind in candidates:
        if i in used_a or j in used_m:
            continue
        used_a.add(i)
        used_m.add(j)
        if kind == "match":
            result.matched += 1
        else:
            result.flags.append(Flag(kind, api_rows[i], manual_rows[j]))
    result.flags += [Flag("missing_in_manual", api=a) for i, a in enumerate(api_rows)
                     if i not in used_a and not _statement_omits(a)]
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


def money_moved(api: list[dict], manual: list[dict]) -> tuple[list[dict], list[dict]]:
    """The rows worth comparing. A 0.00 card check (statements leave it out) and a failed or reversed statement line
    (the bank API leaves it out) moved no money, so neither is ever a discrepancy."""
    return [a for a in api if a["amount"]], [m for m in manual if m.get("state") not in NOT_SPENT]


def raise_flags(result: Result, conn=None) -> int:
    """Add each flag to the shared review queue. Returns how many were new (closed items are never re-raised)."""
    from database.review.queue import table as review_queue

    added = 0
    for f in result.flags:
        item_id = review_queue.add("finance", "txn_mismatch", f.ref_key, f.title, f.payload(), conn=conn)
        if item_id is not None:
            added += 1
            if conn is not None:
                _explain_new(conn, item_id)
    return added


def _explain_new(conn, item_id: int) -> None:
    """Give a freshly raised item its explanation and suggestion. A failure here never fails the reconcile run."""
    from database.review import rules, service
    try:
        service.annotate(conn, item_id)
        rules.apply_rules(conn, item_id)       # an opt-in rule the owner made may handle it (audit row, actor "rule")
    except Exception:
        import logging
        logging.getLogger(__name__).exception("could not explain review item %s", item_id)


def close_stale(conn, result: Result, api: list[dict], manual: list[dict]) -> int:
    """Resolve open txn_mismatch items about rows in this window that are no longer flagged (the data or the matcher was
    fixed since). Items about rows outside the window are left alone. Returns how many were closed."""
    ids = {r["id"] for r in api} | {r["id"] for r in manual}
    current = {f.ref_key for f in result.flags}
    from database.review.actions import table as audit

    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    closed = 0
    for item_id, ref_key in conn.execute(
            "SELECT id, ref_key FROM review_queue WHERE kind = 'txn_mismatch' AND status = 'open'").fetchall():
        parts = ref_key.split("|")
        if len(parts) == 4 and parts[1] in ids and ref_key not in current:
            conn.execute("UPDATE review_queue SET status = 'resolved', resolution = ?, resolved_at = ?, resolved_by = 'auto' "
                         "WHERE id = ?", ("no longer flagged by the reconcile run", now, item_id))
            audit.log(conn, item_id, "auto_resolve", "auto", before={"status": "open"},
                      after={"status": "resolved", "resolution": "no longer flagged by the reconcile run"})
            closed += 1
    return closed


def _first_api_day(conn, acct: dict):
    """The earliest transaction day the bank API holds for this account, or None."""
    if acct["mode"] == "live":
        row = conn.execute("SELECT MIN(substr(timestamp, 1, 10)) FROM transactions WHERE provider IS NOT NULL AND source = ? "
                           "AND currency = ?", (acct["source_label"], acct["currency"].upper())).fetchone()
    else:
        row = conn.execute("SELECT MIN(substr(timestamp, 1, 10)) FROM transactions_staging WHERE bank_account_id = ?",
                           (acct["id"],)).fetchone()
    return date.fromisoformat(row[0]) if row and row[0] else None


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
        first_api = _first_api_day(conn, acct)
        if first_api:                       # the bank API holds history only from when it was linked
            start = max(start, first_api)
        if start >= end:
            continue
        api, manual = load_sides(conn, acct, start.isoformat(), end.isoformat())
        result = reconcile(*money_moved(api, manual))       # close_stale still sees every row, so old items close
        reports.append({"account_id": acct["id"], "api_rows": len(api), "manual_rows": len(manual),
                        "matched": result.matched, "flagged": len(result.flags), "new_flags": raise_flags(result, conn),
                        "closed_stale": close_stale(conn, result, api, manual)})
    conn.commit()
    from database.review import service
    service.wake_snoozed(conn)
    return reports
