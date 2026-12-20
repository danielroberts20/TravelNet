"""
database/review/txn_mismatch.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
The finance ``txn_mismatch`` kind: explanations, suggestions and actions for the five reconcile flag types
(missing_in_manual, missing_in_api, amount_mismatch, date_mismatch, weak_match; see banking/reconcile.py).

Everything here is deterministic text built from the two rows and what the database knows about the account (no AI
call). ``explain`` is read-only. The only action that writes to a money row is ``edit``; the others record the owner's
decision in the queue. Accepting either version never rewrites a row: after the cutover the statement copies are already
out of the ledger (live accounts), and a shadow account's ledger still comes from the upload.

Explanation shape::

    {"version": 1, "type", "headline", "reason", "cause": {"code", "text"} | None,
     "evidence": {"rows": [{"field", "api", "manual", "differs"}], "diff": {"amount", "percent", "days"},
                  "more": {"api": {...}, "manual": {...}}},
     "context": {"same_day": [...], "same_amount": [...], "same_merchant": [...], "conversion_legs": [...]},
     "account": {"id", "name", "mode"} | None, "scope": {"source", "currency"},
     "actions": [{"id", "label", "consequence", "reversible", "needs", "defaults"}],
     "suggestion": {"action", "confidence", "code", "reason", "params"},
     "severity": float | None, "group_key": str, "hash": str}
"""

import hashlib
import json
import re
import sqlite3
from datetime import date, datetime, timedelta

from banking import reconcile as rc
from database.exchange.fx import convert_to_gbp
from database.review.registry import Conflict, Kind, register
from database.transaction.similarity import merchant_text, name_score

KIND = "txn_mismatch"
DOMAIN = "finance"
VERSION = 1

EDITABLE = ("amount", "timestamp", "description")
CONTEXT_DAYS = 7
CONTEXT_LIMIT = 5

_API_MORE = ("booking_date", "value_date", "bank_code", "provider_category", "entry_reference", "upstream_id", "state")
_MANUAL_MORE = ("state", "fees", "transaction_type", "transaction_detail")
_FIELDS = (("Date", "date"), ("Amount", "amount"), ("Currency", "currency"), ("Description", "description"),
           ("Merchant", "merchant"), ("Source", "source"), ("Id", "id"))


# --- row lookup ------------------------------------------------------------------------------------------------------

def _q(conn, sql: str, args: tuple):
    try:
        return conn.execute(sql, args).fetchone()
    except sqlite3.OperationalError:        # a table that an older database does not have
        return None


def _find(conn, brief: dict | None, side: str) -> tuple[dict | None, str | None]:
    """The full row behind a payload brief, and which table holds it: "transactions", "staging" or "manual"."""
    if not brief:
        return None, None
    key = (brief["id"], brief["currency"], brief["source"])
    prov = "IS NOT NULL" if side == "api" else "IS NULL"
    r = _q(conn, f"SELECT * FROM transactions WHERE id = ? AND currency = ? AND source = ? AND provider {prov}", key)
    if r is not None:
        return dict(r), "transactions"
    if side == "api":
        r = _q(conn, "SELECT * FROM transactions_staging WHERE id = ? AND currency = ? AND source = ?", key)
        return (dict(r), "staging") if r is not None else (None, None)
    r = _q(conn, "SELECT * FROM transactions_manual WHERE id = ? AND currency = ? AND source = ?", key)
    return (dict(r), "manual") if r is not None else (None, None)


def _account(conn, api_full, api_table, manual_brief, api_brief) -> dict | None:
    if api_table == "staging" and api_full and api_full.get("bank_account_id") is not None:
        r = _q(conn, "SELECT * FROM bank_accounts WHERE id = ?", (api_full["bank_account_id"],))
        return dict(r) if r is not None else None
    b = manual_brief or api_brief
    if not b:
        return None
    r = _q(conn, "SELECT * FROM bank_accounts WHERE source_label = ? AND upper(currency) = ? AND sandbox = 0 "
                 "AND mode IN ('shadow', 'live') LIMIT 1", (b["source"], b["currency"].upper()))
    return dict(r) if r is not None else None


def statement_newest(conn, source: str, currency: str) -> str | None:
    """The newest day any statement (manual) row holds for this source and currency."""
    days = []
    for sql in ("SELECT MAX(substr(timestamp, 1, 10)) FROM transactions WHERE provider IS NULL AND source = ? AND currency = ?",
                "SELECT MAX(substr(timestamp, 1, 10)) FROM transactions_manual WHERE source = ? AND currency = ?"):
        r = _q(conn, sql, (source, currency))
        if r is not None and r[0]:
            days.append(r[0])
    return max(days) if days else None


# --- wording helpers -------------------------------------------------------------------------------------------------

def _day(row: dict) -> date:
    return date.fromisoformat(str(row["timestamp"])[:10])


def _dlabel(d: date) -> str:
    return f"{d.day} {d:%b %Y}"


def _money(amount: float, cur: str) -> str:
    return f"{abs(amount):,.2f} {cur}"


def _name(row: dict) -> str:
    text = (row.get("merchant") or row.get("description") or "this payment").strip()
    return text if len(text) <= 40 else text[:37] + "..."


def _verb(row: dict) -> str:
    return "paid" if row["amount"] < 0 else "received"


def _gbp_per_unit(row: dict) -> float | None:
    g = row.get("amount_gbp")
    return abs(g) / abs(row["amount"]) if g is not None and row.get("amount") else (1.0 if row.get("currency") == "GBP" else None)


def _brief_row(r: dict, side: str) -> dict:
    return {"side": side, "id": r["id"], "date": str(r["timestamp"])[:10], "amount": r["amount"],
            "currency": r["currency"], "text": _name(r)}


# --- evidence and context --------------------------------------------------------------------------------------------

def _evidence(api: dict | None, manual: dict | None, api_full: dict | None, manual_full: dict | None) -> dict:
    a, m = api_full or api, manual_full or manual

    def val(row, field):
        if row is None:
            return None
        return str(row["timestamp"])[:10] if field == "date" else row.get(field)

    rows = []
    for label, field in _FIELDS:
        av, mv = val(a, field), val(m, field)
        rows.append({"field": label, "api": av, "manual": mv, "differs": a is not None and m is not None and av != mv})
    diff = {"amount": None, "percent": None, "days": None}
    if a and m:
        diff["amount"] = round(abs(a["amount"]) - abs(m["amount"]), 2)
        diff["percent"] = round(100 * diff["amount"] / abs(m["amount"]), 1) if m["amount"] else None
        diff["days"] = (_day(a) - _day(m)).days
    more = {"api": {k: (api_full or {}).get(k) for k in _API_MORE if (api_full or {}).get(k) not in (None, "")},
            "manual": {k: (manual_full or {}).get(k) for k in _MANUAL_MORE if (manual_full or {}).get(k) not in (None, "")}}
    return {"rows": rows, "diff": diff, "more": more}


def _rows_near(conn, anchor: dict, exclude: set, bank_account_id) -> list[tuple[str, dict]]:
    day = _day(anchor)
    lo, hi = (day - timedelta(days=CONTEXT_DAYS)).isoformat(), (day + timedelta(days=CONTEXT_DAYS)).isoformat() + "T23:59:59Z"
    out = []
    try:
        for r in conn.execute("SELECT * FROM transactions WHERE source = ? AND currency = ? AND timestamp >= ? AND timestamp <= ?",
                              (anchor["source"], anchor["currency"], lo, hi)).fetchall():
            out.append(("api" if r["provider"] else "statement", dict(r)))
    except sqlite3.OperationalError:
        pass
    if bank_account_id is not None:
        try:
            for r in conn.execute("SELECT * FROM transactions_staging WHERE bank_account_id = ? AND timestamp >= ? AND timestamp <= ?",
                                  (bank_account_id, lo, hi)).fetchall():
                out.append(("api", dict(r)))
        except sqlite3.OperationalError:
            pass
    return [(s, r) for s, r in out if (r["id"], r["currency"]) not in exclude]


def _context(conn, api, manual, api_full, manual_full, account) -> dict:
    anchor = api_full or manual_full or api or manual
    exclude = {(b["id"], b["currency"]) for b in (api, manual) if b}
    near = _rows_near(conn, anchor, exclude, account["id"] if account else None) if anchor.get("timestamp") else []
    aday, atext = _day(anchor), merchant_text(anchor)
    same_day = [x for x in near if _day(x[1]) == aday]
    same_amount = [x for x in near if abs(abs(x[1]["amount"]) - abs(anchor["amount"])) <= rc.AMOUNT_EXACT]
    same_merchant = [x for x in near if atext and name_score(atext, merchant_text(x[1])) >= rc.WEAK_NAME_MIN]
    legs = []
    if rc._is_conversion(anchor):
        legs = [x for x in near if rc._is_conversion(x[1]) and x[1]["currency"] != anchor["currency"]
                and abs((_day(x[1]) - aday).days) <= 1]
    pick = lambda xs: [_brief_row(r, s) for s, r in xs[:CONTEXT_LIMIT]]  # noqa: E731
    return {"same_day": pick(same_day), "same_amount": pick(same_amount), "same_merchant": pick(same_merchant),
            "conversion_legs": pick(legs)}


# --- per-type analysis -----------------------------------------------------------------------------------------------

def _weekend_between(a: date, b: date) -> bool:
    lo, hi = sorted((a, b))
    return any((lo + timedelta(days=i)).weekday() >= 5 for i in range((hi - lo).days + 1))


def _analyse(conn, typ: str, api: dict | None, manual: dict | None, api_full: dict | None, manual_full: dict | None,
             account: dict | None) -> dict:
    """headline, reason, cause, suggestion for one flag. Pure of side effects."""
    a, m = api_full or api, manual_full or manual
    cause, sug = None, {"action": "ask_later", "confidence": "low", "code": "no_known_cause",
                        "reason": "No known pattern fits this one, so it needs a look by hand.", "params": {}}
    reason = ""
    if typ == "amount_mismatch":
        gap = abs(abs(a["amount"]) - abs(m["amount"]))
        pct = 100 * gap / abs(m["amount"]) if m["amount"] else 0.0
        headline = (f"The bank API says you {_verb(a)} {_money(a['amount'], a['currency'])} at {_name(a)} on "
                    f"{_dlabel(_day(a))}; your statement shows {_money(m['amount'], m['currency'])}.")
        reason = (f"Same merchant and day, but the amounts differ by {gap:,.2f} ({pct:.1f}%), which is outside the "
                  f"{100 * rc.AMOUNT_PCT:.0f}% tolerance for a clean match.") if pct > 100 * rc.AMOUNT_PCT else (
                  f"Same merchant and day, but the amounts differ by {gap:,.2f} ({pct:.1f}%), and the statement's fee "
                  f"does not account for it.")
        charge = rc._charged(a)
        if gap <= 0.10 or pct <= 0.5:
            cause = {"code": "rounding", "text": "The gap is small enough to be bank rounding."}
            sug = {"action": "accept_api", "confidence": "high", "code": "rounding",
                   "reason": "A gap this small is rounding, so the bank's own figure is fine.", "params": {}}
        elif charge and charge[1] == m["currency"] and abs(charge[0] - abs(m["amount"])) <= 0.02:
            cause = {"code": "charge_vs_settled", "text": f"The API description states a card charge of "
                     f"{charge[0]:,.2f} {charge[1]}, which equals the statement figure."}
            sug = {"action": "accept_api", "confidence": "medium", "code": "charge_vs_settled",
                   "reason": "Both numbers are real: one is the charge, the other what settled.", "params": {}}
        elif rc._is_conversion(a) and rc._is_conversion(m):
            cause = {"code": "conversion_rate", "text": "This is a currency conversion; each side applies its own rate and fee."}
            sug = {"action": "accept_api", "confidence": "medium", "code": "conversion_rate",
                   "reason": "Conversions differ by the rate each side used.", "params": {}}
        elif "pend" in str(a.get("state") or "").lower():
            cause = {"code": "pending_vs_booked", "text": "The API row is still pending, so the final amount may differ."}
            sug = {"action": "snooze", "confidence": "medium", "code": "pending_vs_booked",
                   "reason": "A pending amount can still change; check again after it books.", "params": {"until": "7d"}}
    elif typ == "date_mismatch":
        days = abs((_day(a) - _day(m)).days)
        headline = (f"The bank API dates {_name(a)} ({_money(a['amount'], a['currency'])}) {_dlabel(_day(a))}; your "
                    f"statement dates it {_dlabel(_day(m))}, {days} days apart.")
        reason = f"Same amount, but the dates are {days} days apart, more than the {rc.DATE_TOL_DAYS}-day tolerance."
        basis = next((k for k in ("value_date", "booking_date") if a.get(k) and str(a[k])[:10] == str(m["timestamp"])[:10]), None)
        if basis:
            cause = {"code": "date_basis", "text": f"The statement uses the {basis.replace('_', ' ')} the API also reports."}
            sug = {"action": "accept_api", "confidence": "high", "code": "date_basis",
                   "reason": "Both dates are real; the two sources just pick a different one.", "params": {}}
        elif _weekend_between(_day(a), _day(m)):
            cause = {"code": "weekend", "text": "A weekend sits between the two dates, so the bank booked it on the next working day."}
            sug = {"action": "accept_api", "confidence": "high" if days <= 3 else "medium", "code": "weekend",
                   "reason": "Weekend booking delays are normal.", "params": {}}
        elif _day(a).month != _day(m).month:
            cause = {"code": "month_end", "text": "The two dates fall either side of a month end."}
            sug = {"action": "accept_api", "confidence": "medium", "code": "month_end",
                   "reason": "Month-end booking shifts are common.", "params": {}}
    elif typ == "weak_match":
        score = name_score(merchant_text(a), merchant_text(m))
        gap = abs(abs(a["amount"]) - abs(m["amount"]))
        days = abs((_day(a) - _day(m)).days)
        headline = (f"These may be the same payment: the API has {_money(a['amount'], a['currency'])} on "
                    f"{_dlabel(_day(a))}, the statement {_money(m['amount'], m['currency'])} on {_dlabel(_day(m))}.")
        reason = (f"Names agree ({100 * score:.0f}% similar) but the amount differs by {gap:,.2f} and the dates by {days} days, "
                  f"so it is not a clean match.")
        cause = {"code": "name_similarity", "text": f"Merchant names are {100 * score:.0f}% similar."}
        sug = {"action": "ask_later", "confidence": "low", "code": "needs_a_look",
               "reason": "Probably one payment, but both amount and date are off; look at the two rows.", "params": {}}
    elif typ == "missing_in_manual" and abs(api["amount"]) == 0:
        headline = (f"The bank API has a zero-amount entry ({_name(api)}) on {_dlabel(_day(api))} that your statement "
                    f"does not list.")
        reason = "No statement row matched it."
        cause = {"code": "zero_amount", "text": "It moves no money (a card check or a declined attempt), so a statement does not list it."}
        sug = {"action": "dismiss", "confidence": "high", "code": "zero_amount",
               "reason": "An entry with no amount has nothing to reconcile.", "params": {"reason": "zero_amount"}}
    elif typ == "missing_in_manual":
        headline = (f"The bank API has a {_money(api['amount'], api['currency'])} payment "
                    f"({_name(api)}) on {_dlabel(_day(api))} that your statement does not list.")
        newest = statement_newest(conn, api["source"], api["currency"]) if not account else statement_newest(
            conn, account.get("source_label") or api["source"], api["currency"])
        if newest is None or str(api["timestamp"])[:10] > newest:
            reason = "No statement row matched it."
            cause = {"code": "statement_not_uploaded",
                     "text": f"Your newest statement row for this account is {newest or 'missing'}, so the statement for this period is not uploaded yet."}
            sug = {"action": "snooze", "confidence": "high", "code": "statement_not_uploaded",
                   "reason": "It will most likely match once the next statement is uploaded.",
                   "params": {"until": "next_upload"}}
        else:
            reason = "No statement row within five days matched it, although the statement covers this date."
            cause = {"code": "absent_from_statement", "text": "The statement covers this date but does not list it."}
    elif abs(manual["amount"]) == 0:        # missing_in_api, zero amount
        headline = (f"Your statement lists a zero-amount entry ({_name(manual)}) on {_dlabel(_day(manual))} that the bank API "
                    f"does not have.")
        reason = "No API row within five days matched it."
        cause = {"code": "zero_amount", "text": "It moves no money, so there is nothing to reconcile."}
        sug = {"action": "dismiss", "confidence": "high", "code": "zero_amount",
               "reason": "An entry with no amount has nothing to reconcile.", "params": {"reason": "zero_amount"}}
    else:   # missing_in_api
        headline = (f"Your statement lists a {_money(manual['amount'], manual['currency'])} payment "
                    f"({_name(manual)}) on {_dlabel(_day(manual))} that the bank API does not have.")
        reason = "No API row within five days matched it."
        link = rc._first_api_day(conn, account) if account else None
        if link and _day(manual) < link:
            reason = "No API row matched it, and it is older than the API's history."
            cause = {"code": "before_link", "text": f"The account was linked on {_dlabel(link)}; the API holds nothing earlier."}
            sug = {"action": "dismiss", "confidence": "high", "code": "before_link",
                   "reason": "The API cannot have a row from before the account was linked.",
                   "params": {"reason": "before_link_date"}}
        elif not link:
            cause = {"code": "no_api_history", "text": "The bank API holds no rows for this account yet."}
    return {"headline": headline, "reason": reason, "cause": cause, "suggestion": sug}


def _severity(typ: str, api, manual, api_full, manual_full) -> float | None:
    a, m = api_full or api, manual_full or manual
    if typ in ("amount_mismatch", "weak_match") and a and m:
        gap = abs(abs(a["amount"]) - abs(m["amount"]))
        rate = _gbp_per_unit(m) or _gbp_per_unit(a)
        return round(gap * (rate if rate is not None else 1.0), 2)
    row = a or m
    rate = _gbp_per_unit(row)
    return round(abs(row["amount"]) * (rate if rate is not None else 1.0), 2)


def _group_key(typ: str, ev: dict, cause, scope: dict) -> str:
    d = ev["diff"]
    if typ in ("amount_mismatch", "weak_match") and d["percent"] is not None:
        band = "<1%" if abs(d["percent"]) < 1 else "<3%" if abs(d["percent"]) < 3 else ">=3%"
    elif typ == "date_mismatch" and d["days"] is not None:
        band = f"{abs(d['days'])}d"
    else:
        band = "-"
    return f"{typ}|{scope['source']}|{(cause or {}).get('code', 'none')}|{band}"


# --- actions ---------------------------------------------------------------------------------------------------------

def _actions(typ: str, api, manual, api_full, manual_full, manual_table, account, suggestion) -> list[dict]:
    live = bool(account and account.get("mode") == "live")
    ledger = ("The ledger already holds the API row" if live
              else "Your ledger still comes from the statement upload") + ", so no money rows change. Reversible."
    out = []
    if api:
        out.append({"id": "accept_api", "label": "Accept the API version", "reversible": True, "needs": [], "defaults": {},
                    "consequence": f"Records that the bank API's figure is right and closes this item. {ledger}"})
    if manual:
        out.append({"id": "accept_statement", "label": "Accept the statement version", "reversible": True, "needs": [],
                    "defaults": {},
                    "consequence": "Records that the statement's figure is right and the API row is intentionally different; "
                                   "closes this item. No money rows change. Reversible."})
    if api and manual and manual_table == "transactions" and typ in ("amount_mismatch", "date_mismatch", "weak_match"):
        a, m = api_full or api, manual_full or manual
        defaults = {}
        if typ in ("amount_mismatch", "weak_match"):
            defaults["amount"] = a["amount"]
        if typ in ("date_mismatch", "weak_match"):
            defaults["timestamp"] = a["timestamp"]
        bits = []
        if "amount" in defaults:
            bits.append(f"the ledger amount from {m['amount']:.2f} to {a['amount']:.2f} {m['currency']} (GBP recomputed)")
        if "timestamp" in defaults:
            bits.append(f"the ledger date from {str(m['timestamp'])[:10]} to {str(a['timestamp'])[:10]}")
        out.append({"id": "edit", "label": "Edit the ledger row", "reversible": True, "needs": list(EDITABLE),
                    "defaults": defaults,
                    "consequence": "Updates " + " and ".join(bits) + ". Takes a database snapshot first and stores the old "
                    "values. Undo restores them unless the row has changed since."})
    out.append({"id": "dismiss", "label": "Dismiss with a reason", "reversible": True, "needs": ["reason"], "defaults": {},
                "consequence": "Closes this item and it is never raised again. The reason is kept in the history. Reversible."})
    out.append({"id": "snooze", "label": "Snooze", "reversible": True, "needs": ["until"], "defaults": {"until": "next_upload"},
                "consequence": "Hides it until the date you pick, or until the next statement upload for this account. "
                               "It returns by itself."})
    out.append({"id": "ask_later", "label": "Ask me later", "reversible": True, "needs": [], "defaults": {},
                "consequence": "Moves it to the bottom of the list without deciding."})
    return out


# --- explain ---------------------------------------------------------------------------------------------------------

def explain(conn, item: dict) -> dict:
    payload = item["payload"] or {}
    typ = payload.get("type")
    api, manual = payload.get("api"), payload.get("manual")
    if typ not in rc.FLAG_TYPES or not (api or manual):
        raise ValueError(f"cannot explain a {typ!r} item")
    api_full, api_table = _find(conn, api, "api")
    manual_full, manual_table = _find(conn, manual, "manual")
    account = _account(conn, api_full, api_table, manual, api)
    a, m = api_full or api, manual_full or manual
    scope = {"source": (manual or api)["source"], "currency": (manual or api)["currency"]}
    if account and account.get("source_label"):
        scope["source"] = account["source_label"]
    analysis = _analyse(conn, typ, api, manual, api_full, manual_full, account)
    ev = _evidence(api, manual, api_full, manual_full)
    sug = analysis["suggestion"]
    acts = _actions(typ, api, manual, api_full, manual_full, manual_table, account, sug)
    if sug["action"] not in {x["id"] for x in acts}:       # e.g. nothing to accept on a missing side
        sug = {"action": "ask_later", "confidence": "low", "code": "no_known_cause",
               "reason": "No known pattern fits this one, so it needs a look by hand.", "params": {}}
    ex = {
        "version": VERSION, "type": typ, "headline": analysis["headline"], "reason": analysis["reason"],
        "cause": analysis["cause"], "evidence": ev,
        "context": _context(conn, api, manual, api_full, manual_full, account),
        "account": ({"id": account["id"], "name": account.get("name"), "mode": account["mode"]} if account else None),
        "scope": scope, "actions": acts, "suggestion": sug,
        "severity": _severity(typ, api, manual, api_full, manual_full),
        "group_key": _group_key(typ, ev, analysis["cause"], scope),
    }
    ex["hash"] = hashlib.sha1(json.dumps({k: ex[k] for k in ("headline", "reason", "evidence", "context", "account", "actions",
                                                                "suggestion")}, sort_keys=True, default=str).encode()).hexdigest()[:16]
    return ex


# --- apply / undo ----------------------------------------------------------------------------------------------------

_RESOLVE = {"accept_api": "accepted the bank API version", "accept_statement": "accepted the statement version"}
_LEDGER_COLS = ("amount", "timestamp", "description", "amount_gbp", "amount_normalised")


def _ledger_key(manual: dict) -> tuple:
    return (manual["id"], manual["currency"], manual["source"])


def _edit(conn, item: dict, params: dict, ctx: dict) -> dict:
    payload = item["payload"] or {}
    manual_full, table = _find(conn, payload.get("manual"), "manual")
    if manual_full is None or table != "transactions":
        raise ValueError("only a statement row in the ledger can be edited")
    unknown = set(params) - set(EDITABLE)
    changes = {k: params[k] for k in EDITABLE if params.get(k) is not None}
    if unknown or not changes:
        raise ValueError(f"give at least one of {', '.join(EDITABLE)} (and nothing else)")
    new = dict(manual_full)
    if "amount" in changes:
        amt = float(changes["amount"])
        if amt == 0 or (amt < 0) != (manual_full["amount"] < 0):
            raise ValueError("the amount must be non-zero and keep its sign")
        new["amount"] = round(amt, 2)
    if "timestamp" in changes:
        ts = str(changes["timestamp"])
        datetime.fromisoformat(ts.replace("Z", "+00:00"))       # raises ValueError if not a timestamp
        new["timestamp"] = ts
    if "description" in changes:
        new["description"] = str(changes["description"])[:200]
    if new["amount"] != manual_full["amount"] or str(new["timestamp"])[:10] != str(manual_full["timestamp"])[:10]:
        gbp = convert_to_gbp(new["amount"], new["currency"], date.fromisoformat(str(new["timestamp"])[:10]))
        if gbp is None and manual_full.get("amount_gbp") is not None and manual_full["amount"]:
            gbp = round(manual_full["amount_gbp"] * new["amount"] / manual_full["amount"], 6)
        new["amount_gbp"] = gbp if gbp is not None else manual_full.get("amount_gbp")
    if new["amount"] != manual_full["amount"] and manual_full.get("amount_normalised") is not None and manual_full["amount"]:
        new["amount_normalised"] = round(manual_full["amount_normalised"] * new["amount"] / manual_full["amount"], 6)
    changed = {c: (manual_full.get(c), new.get(c)) for c in _LEDGER_COLS if manual_full.get(c) != new.get(c)}
    if not changed:
        raise ValueError("nothing would change")
    snapshot = ctx["snapshot"]() if ctx.get("snapshot") else None       # before the first write
    key = _ledger_key(manual_full)
    sets = ", ".join(f"{c} = ?" for c in changed)
    cur = conn.execute(f"UPDATE transactions SET {sets} WHERE id = ? AND currency = ? AND source = ? AND provider IS NULL",
                       (*[v[1] for v in changed.values()], *key))
    if cur.rowcount != 1:
        raise ValueError("the ledger row is gone")
    return {"close": ("resolved", "edited the ledger row to match the API"),
            "ledger": {"key": list(key), "before": {c: v[0] for c, v in changed.items()},
                       "after": {c: v[1] for c, v in changed.items()}},
            "snapshot": str(snapshot) if snapshot else None}


def apply(conn, item: dict, action: str, params: dict, ctx: dict) -> dict | None:
    if action in _RESOLVE:
        return {"close": ("resolved", _RESOLVE[action]), "ledger": None}
    if action == "edit":
        return _edit(conn, item, params or {}, ctx)
    return None


def undo(conn, item: dict, action_row: dict) -> None:
    led = (action_row.get("after") or {}).get("ledger")
    if not led:
        return
    key = tuple(led["key"])
    row = _q(conn, "SELECT * FROM transactions WHERE id = ? AND currency = ? AND source = ? AND provider IS NULL", key)
    if row is None:
        raise Conflict("the ledger row no longer exists")
    cur = dict(row)
    stale = [c for c, v in led["after"].items() if cur.get(c) != v]
    if stale:
        raise Conflict(f"the ledger row has changed since ({', '.join(stale)}); restore it by hand from the snapshot")
    sets = ", ".join(f"{c} = ?" for c in led["before"])
    conn.execute(f"UPDATE transactions SET {sets} WHERE id = ? AND currency = ? AND source = ? AND provider IS NULL",
                 (*led["before"].values(), *key))


register(DOMAIN, KIND, Kind(explain=explain, apply=apply, undo=undo))
