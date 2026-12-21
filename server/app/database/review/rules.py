"""
database/review/rules.py
~~~~~~~~~~~~~~~~~~~~~~~~
Opt-in rules for review items: "always do this for items like these".

A rule is made only when the owner presses Create (the card offers one after the same decision has been made by hand
three times). It matches one pattern exactly (the item's ``group_key``: flag type, account, likely cause, size band), and
optionally one merchant and a money cap. It can only dismiss, accept the API version, accept the statement version or
snooze: never edit, and never touch a money row. A rule runs when the reconcile run raises a new item, through the same
``service.perform`` a person uses, so every item it handles has an audit row (actor ``rule``) and can be undone.
"""

import json
import logging
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

from database.base import BaseTable
from database.connection import get_conn
from database.review import service

logger = logging.getLogger(__name__)

ALLOWED_ACTIONS = ("dismiss", "accept_api", "accept_statement", "snooze")
OFFER_AFTER = 3                 # similar decisions made by hand before a rule is offered
DEFAULT_MAX_SEVERITY = 50.0     # money at stake (GBP) above which a rule leaves the item to the owner

_DDL = """
    CREATE TABLE IF NOT EXISTS review_rules (
        id            INTEGER PRIMARY KEY AUTOINCREMENT,
        name          TEXT NOT NULL,
        domain        TEXT NOT NULL DEFAULT 'finance',
        kind          TEXT NOT NULL DEFAULT 'txn_mismatch',
        condition     TEXT NOT NULL,
        action        TEXT NOT NULL CHECK (action IN ('dismiss', 'accept_api', 'accept_statement', 'snooze')),
        params        TEXT,
        enabled       INTEGER NOT NULL DEFAULT 1,
        hits          INTEGER NOT NULL DEFAULT 0,
        last_hit_at   TEXT,
        created_at    TEXT NOT NULL,
        updated_at    TEXT
    )
"""

TYPE_WORDS = {
    "missing_in_manual": "bank entries missing from the statement",
    "missing_in_api": "statement rows missing from the bank API",
    "amount_mismatch": "amounts that differ",
    "date_mismatch": "dates that differ",
    "weak_match": "weak matches",
}
ACTION_WORDS = {
    "dismiss": "dismiss", "accept_api": "accept the API version", "accept_statement": "accept the statement version",
    "snooze": "snooze",
}


@dataclass
class ReviewRuleRecord:
    name: str
    condition: dict
    action: str
    params: dict | None = None
    domain: str = "finance"
    kind: str = "txn_mismatch"


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _rule(r) -> dict:
    d = dict(r)
    d["condition"] = json.loads(d["condition"])
    d["params"] = json.loads(d["params"]) if d.get("params") else {}
    d["enabled"] = bool(d["enabled"])
    d["description"] = describe(d)
    return d


def _merchant(payload: dict | None) -> str | None:
    p = payload or {}
    for side in ("api", "manual"):
        row = p.get(side) or {}
        m = row.get("merchant") or row.get("description")
        if m:
            return str(m).strip().lower()
    return None


def describe(rule: dict) -> str:
    """The rule in plain words, built from the pattern signature."""
    c = rule["condition"]
    parts = str(c.get("group_key", "")).split("|")
    typ, account, cause = (parts + ["", "", ""])[:3]
    text = f"When there are {TYPE_WORDS.get(typ, typ.replace('_', ' '))}"
    if account:
        text += f" on {account}"
    text += f", with likely cause: {cause.replace('_', ' ')}" if cause and cause != "none" else ", with no known cause"
    if c.get("merchant"):
        text += f", only for {c['merchant']}"
    cap = c.get("max_severity")
    text += f", and at most £{cap:g} at stake" if cap is not None else ", whatever the amount"
    p = rule.get("params") or {}
    act = ACTION_WORDS.get(rule["action"], rule["action"])
    detail = f" ({p['reason'].replace('_', ' ')})" if p.get("reason") else f" ({p['until'].replace('_', ' ')})" if p.get("until") else ""
    return f"{text}: {act}{detail}."


class ReviewRulesTable(BaseTable[ReviewRuleRecord]):

    def init(self) -> None:
        with get_conn() as conn:
            conn.execute(_DDL)

    def insert(self, record: ReviewRuleRecord) -> None:
        with get_conn() as conn:
            create(conn, {"name": record.name, "action": record.action, "params": record.params, **record.condition})


table = ReviewRulesTable()


# --- matching and running ----------------------------------------------------------------------------------------------

def matches(item: dict, rule: dict) -> bool:
    """True if the rule's exact pattern, merchant and money cap all fit this open item."""
    c = rule["condition"]
    if item.get("group_key") != c.get("group_key"):
        return False
    if c.get("merchant") and _merchant(item.get("payload")) != str(c["merchant"]).strip().lower():
        return False
    cap = c.get("max_severity")
    return cap is None or (item.get("severity") or 0) <= cap


def _open_items(conn, group_key: str | None = None) -> list[dict]:
    sql = "SELECT * FROM review_queue WHERE status = 'open' AND snoozed_until IS NULL AND kind = 'txn_mismatch' AND group_key IS NOT NULL"
    args: tuple = ()
    if group_key:
        sql, args = sql + " AND group_key = ?", (group_key,)
    from database.review.queue import _row
    return [_row(r) for r in conn.execute(sql, args).fetchall()]


def _enabled_rules(conn) -> list[dict]:
    return [_rule(r) for r in conn.execute("SELECT * FROM review_rules WHERE enabled = 1 ORDER BY id").fetchall()]


def _run_rule(conn, rule: dict, item: dict) -> bool:
    params = {**(rule["params"] or {}), "rule_id": rule["id"]}
    try:
        service.perform(conn, item["id"], rule["action"], params, None, actor="rule")
    except (service.NotFound, ValueError):
        conn.rollback()
        logger.info("rule %s could not handle review item %s", rule["id"], item["id"], exc_info=True)
        return False
    conn.execute("UPDATE review_rules SET hits = hits + 1, last_hit_at = ? WHERE id = ?", (_now(), rule["id"]))
    conn.commit()
    return True


def apply_rules(conn, item_id: int) -> int | None:
    """Run the first matching enabled rule on one freshly raised item. Returns the rule id that handled it, or None."""
    from database.review.queue import _row
    r = conn.execute("SELECT * FROM review_queue WHERE id = ?", (item_id,)).fetchone()
    if r is None or r["status"] != "open" or r["kind"] != "txn_mismatch":
        return None
    item = _row(r)
    for rule in _enabled_rules(conn):
        if matches(item, rule) and _run_rule(conn, rule, item):
            return rule["id"]
    return None


def sweep(conn, rule_id: int) -> int:
    """Apply one rule to the items that are open now. Returns how many it handled."""
    rule = get(conn, rule_id)
    if rule is None or not rule["enabled"]:
        return 0
    return sum(1 for it in _open_items(conn, rule["condition"]["group_key"]) if matches(it, rule) and _run_rule(conn, rule, it))


# --- creating and listing ----------------------------------------------------------------------------------------------

def _clean(spec: dict) -> dict:
    action = spec.get("action")
    if action not in ALLOWED_ACTIONS:
        raise ValueError(f"a rule can only {', '.join(ALLOWED_ACTIONS)} (never edit)")
    key = str(spec.get("group_key") or "").strip()
    if not key:
        raise ValueError("group_key is required")
    params = dict(spec.get("params") or {})
    if action == "dismiss":
        if params.get("reason") not in service.DISMISS_REASONS:
            raise ValueError(f"reason must be one of {', '.join(service.DISMISS_REASONS)}")
        params = {"reason": params["reason"]}
    elif action == "snooze":
        until = str(params.get("until") or "next_upload")
        if not (until == "next_upload" or (until.endswith("d") and until[:-1].isdigit())):
            raise ValueError("snooze until must be next_upload or a number of days like 7d")
        params = {"until": until}
    else:
        params = {}
    cap = spec.get("max_severity", DEFAULT_MAX_SEVERITY)
    if cap is not None:
        cap = float(cap)
        if cap < 0:
            raise ValueError("max_severity cannot be negative")
    cond = {"group_key": key, "max_severity": cap}
    if spec.get("merchant"):
        cond["merchant"] = str(spec["merchant"]).strip().lower()[:80]
    return {"action": action, "params": params, "condition": cond}


def _default_name(clean: dict) -> str:
    typ = clean["condition"]["group_key"].split("|")[0]
    acct = (clean["condition"]["group_key"].split("|") + ["", ""])[1]
    return f"{ACTION_WORDS[clean['action']].capitalize()}: {TYPE_WORDS.get(typ, typ.replace('_', ' '))}{' on ' + acct if acct else ''}"[:80]


def preview(conn, spec: dict) -> dict:
    """How many open items the rule would cover right now. Changes nothing."""
    c = _clean(spec)
    rule = {"condition": c["condition"], "action": c["action"], "params": c["params"]}
    items = [i for i in _open_items(conn, c["condition"]["group_key"]) if matches(i, rule)]
    ex = [(i.get("explanation") or {}).get("headline") or i["title"] for i in items[:3]]
    return {"would_cover": len(items), "examples": ex, "description": describe(rule)}


def create(conn, spec: dict) -> dict:
    c = _clean(spec)
    dup = conn.execute("SELECT id, condition FROM review_rules WHERE action = ? AND params IS ?", (c["action"], json.dumps(c["params"]) if c["params"] else None)).fetchall()
    for r in dup:
        old = json.loads(r["condition"])
        if old.get("group_key") == c["condition"]["group_key"] and old.get("merchant") == c["condition"].get("merchant"):
            raise ValueError(f"a rule for this pattern already exists (rule {r['id']})")
    name = (spec.get("name") or "").strip()[:80] or _default_name(c)
    cur = conn.execute(
        "INSERT INTO review_rules (name, condition, action, params, created_at) VALUES (?, ?, ?, ?, ?)",
        (name, json.dumps(c["condition"]), c["action"], json.dumps(c["params"]) if c["params"] else None, _now()))
    conn.commit()
    rule = get(conn, cur.lastrowid)
    applied = sweep(conn, rule["id"]) if spec.get("apply_now") else 0
    return {"rule": get(conn, rule["id"]), "applied": applied}


def get(conn, rule_id: int) -> dict | None:
    r = conn.execute("SELECT * FROM review_rules WHERE id = ?", (rule_id,)).fetchone()
    return _rule(r) if r else None


def list_rules(conn) -> list[dict]:
    return [_rule(r) for r in conn.execute("SELECT * FROM review_rules ORDER BY enabled DESC, id DESC").fetchall()]


def update(conn, rule_id: int, changes: dict) -> dict:
    """Enable or disable a rule, rename it, or change its money cap. Raises NotFound."""
    rule = get(conn, rule_id)
    if rule is None:
        raise service.NotFound(f"no review rule {rule_id}")
    if "enabled" in changes:
        conn.execute("UPDATE review_rules SET enabled = ? WHERE id = ?", (1 if changes["enabled"] else 0, rule_id))
    if "name" in changes and str(changes["name"]).strip():
        conn.execute("UPDATE review_rules SET name = ? WHERE id = ?", (str(changes["name"]).strip()[:80], rule_id))
    if "max_severity" in changes:
        cap = changes["max_severity"]
        cap = None if cap is None else float(cap)
        if cap is not None and cap < 0:
            raise ValueError("max_severity cannot be negative")
        cond = {**rule["condition"], "max_severity": cap}
        conn.execute("UPDATE review_rules SET condition = ? WHERE id = ?", (json.dumps(cond), rule_id))
    conn.execute("UPDATE review_rules SET updated_at = ? WHERE id = ?", (_now(), rule_id))
    conn.commit()
    return get(conn, rule_id)


# --- the offer ("Always do this?") ---------------------------------------------------------------------------------------

def offer(conn, item_id: int) -> dict | None:
    """After a decision by hand: if the owner has now made the same decision on three or more items with this pattern
    (none undone), and no rule exists for it, describe the rule that could be made. Never creates anything."""
    row = conn.execute("SELECT * FROM review_queue WHERE id = ?", (item_id,)).fetchone()
    if row is None or row["kind"] != "txn_mismatch" or not row["group_key"]:
        return None
    last = actions_latest(conn, item_id)
    if last is None or last["action"] not in ALLOWED_ACTIONS or last["actor"] != "manual":
        return None
    key = row["group_key"]
    p = last.get("params") or {}
    ident = (last["action"], p.get("reason") if last["action"] == "dismiss" else p.get("until") if last["action"] == "snooze" else None)
    similar, merchants = [], set()
    for r in conn.execute(
            "SELECT ra.params, ra.action, q.payload FROM review_actions ra JOIN review_queue q ON q.id = ra.item_id "
            "WHERE ra.actor = 'manual' AND ra.undone_at IS NULL AND ra.action = ? AND q.group_key = ?", (last["action"], key)).fetchall():
        rp = json.loads(r["params"]) if r["params"] else {}
        got = rp.get("reason") if r["action"] == "dismiss" else rp.get("until") if r["action"] == "snooze" else None
        if got == ident[1]:
            similar.append(r)
            merchants.add(_merchant(json.loads(r["payload"]) if r["payload"] else None))
    if len(similar) < OFFER_AFTER:
        return None
    spec = {"group_key": key, "action": last["action"],
            "params": {"reason": ident[1]} if last["action"] == "dismiss" else {"until": ident[1]} if last["action"] == "snooze" else {}}
    for r in conn.execute("SELECT condition FROM review_rules WHERE action = ?", (last["action"],)).fetchall():
        if json.loads(r["condition"]).get("group_key") == key:
            return None                                  # already covered by a rule (enabled or not)
    clean = _clean(spec)
    pv = preview(conn, spec)
    common = next(iter(merchants)) if len(merchants) == 1 and None not in merchants else None
    return {"group_key": key, "action": last["action"], "params": clean["params"], "similar": len(similar),
            "would_cover": pv["would_cover"], "description": pv["description"], "name": _default_name(clean),
            "merchant": common, "max_severity": DEFAULT_MAX_SEVERITY}


def actions_latest(conn, item_id: int) -> dict | None:
    from database.review.actions import table as actions
    return actions.latest_live(conn, item_id)


# --- the Auto-handled log and the digest ---------------------------------------------------------------------------------

def auto_handled(conn, days: int = 7, limit: int = 200) -> dict:
    """Items closed or changed without a person: by a rule (can be undone here) and by the reconcile run itself."""
    since = (datetime.now(timezone.utc) - timedelta(days=max(1, min(int(days), 365)))).strftime("%Y-%m-%dT%H:%M:%SZ")
    rows = conn.execute(
        "SELECT ra.id, ra.item_id, ra.action, ra.actor, ra.params, ra.created_at, ra.undone_at, q.title, q.severity, q.explanation, q.status "
        "FROM review_actions ra JOIN review_queue q ON q.id = ra.item_id "
        "WHERE ra.created_at >= ? AND ((ra.actor = 'rule' AND ra.action != 'undo') OR ra.action = 'auto_resolve') "
        "ORDER BY ra.id DESC LIMIT ?", (since, int(limit))).fetchall()
    names = {r["id"]: r["name"] for r in conn.execute("SELECT id, name FROM review_rules").fetchall()}
    out = []
    for r in rows:
        p = json.loads(r["params"]) if r["params"] else {}
        rid = p.get("rule_id")
        ex = json.loads(r["explanation"]) if r["explanation"] else {}
        out.append({"action_id": r["id"], "item_id": r["item_id"], "action": r["action"], "source": "rule" if r["actor"] == "rule" else "reconcile",
                    "rule_id": rid, "rule_name": names.get(rid), "handled_at": r["created_at"], "undone": bool(r["undone_at"]),
                    "undoable": r["actor"] == "rule" and not r["undone_at"], "headline": ex.get("headline") or r["title"],
                    "severity": r["severity"], "item_status": r["status"]})
    return {"days": days, "items": out, "total": len(out)}


def digest(conn, days: int = 7) -> dict:
    """What the rules did in the last ``days``: totals per rule, for the weekly push."""
    log = auto_handled(conn, days, 1000)
    per: dict[str, int] = {}
    for i in log["items"]:
        if i["source"] == "rule" and not i["undone"]:
            per[i["rule_name"] or f"rule {i['rule_id']}"] = per.get(i["rule_name"] or f"rule {i['rule_id']}", 0) + 1
    total = sum(per.values())
    top = sorted(per.items(), key=lambda kv: -kv[1])[:4]
    body = "; ".join(f"{n} × {name}" for name, n in top) if top else ""
    return {"days": days, "total": total, "by_rule": dict(per), "body": body}
