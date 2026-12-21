"""
database/review/bulk.py
~~~~~~~~~~~~~~~~~~~~~~~
Groups of look-alike review items, and one action applied to many items at once.

A group is every open, unsnoozed item that shares a pattern signature (``group_key``) and a suggested action. Bulk apply
never has its own write path: it calls ``service.perform`` once per item, so each item still gets its own audit row (all
rows of one run share a ``batch_id``) and its own undo. Only the actions that write no money row can run in bulk;
``edit`` cannot. A row that fails is reported and the rest still go through.
"""

import json
import uuid

from database.review import service
from database.review.actions import table as actions
from database.review.registry import Conflict

BULK_ACTIONS = ("accept_api", "accept_statement", "dismiss", "snooze", "ask_later")
MAX_BULK = 100
EXAMPLES = 3


def _expl(row) -> dict:
    return json.loads(row["explanation"]) if row["explanation"] else {}


def groups(conn, domain: str = "finance") -> dict:
    """Open, unsnoozed ``txn_mismatch`` items by pattern. Groups of one are counted in ``singles``, not listed."""
    rows = conn.execute(
        "SELECT id, title, severity, created_at, group_key, suggested_action, confidence, explanation FROM review_queue "
        "WHERE status = 'open' AND domain = ? AND kind = 'txn_mismatch' AND snoozed_until IS NULL AND group_key IS NOT NULL "
        "ORDER BY COALESCE(severity, 0) DESC, id", (domain,)).fetchall()
    by: dict[tuple, list] = {}
    for r in rows:
        by.setdefault((r["group_key"], r["suggested_action"], r["confidence"]), []).append(r)
    out, singles = [], 0
    for (key, action, conf), items in by.items():
        if len(items) < 2:
            singles += len(items)
            continue
        ex = _expl(items[0])
        out.append({
            "key": key, "count": len(items), "type": ex.get("type"), "account": (ex.get("account") or {}).get("name") or (ex.get("scope") or {}).get("source"),
            "currency": (ex.get("scope") or {}).get("currency"), "cause": (ex.get("cause") or {}).get("text"),
            "suggestion": {"action": action, "confidence": conf, "reason": (ex.get("suggestion") or {}).get("reason"),
                           "params": (ex.get("suggestion") or {}).get("params") or {}},
            "severity": round(sum(i["severity"] or 0 for i in items), 2),
            "item_ids": [i["id"] for i in items][:MAX_BULK],
            "truncated": len(items) > MAX_BULK,
            "examples": [{"id": i["id"], "headline": _expl(i).get("headline") or i["title"], "severity": i["severity"]}
                         for i in items[:EXAMPLES]],
        })
    out.sort(key=lambda g: (-(g["severity"] or 0), -g["count"]))
    return {"groups": out, "singles": singles}


def _params_for(action: str, params: dict, ex: dict) -> dict:
    """The params for one item: what the request gave, else (only for the item's own suggestion) the suggested ones."""
    if params:
        return params
    sug = ex.get("suggestion") or {}
    return dict(sug.get("params") or {}) if sug.get("action") == action else {}


def _check(action: str, item_ids: list[int]) -> list[int]:
    if action not in BULK_ACTIONS:
        raise ValueError(f"{action!r} cannot be applied in bulk (allowed: {', '.join(BULK_ACTIONS)}); edit one item at a time")
    ids = list(dict.fromkeys(int(i) for i in item_ids or []))
    if not ids:
        raise ValueError("no items selected")
    if len(ids) > MAX_BULK:
        raise ValueError(f"at most {MAX_BULK} items per bulk action; select fewer")
    return ids


def preview(conn, item_ids: list[int], action: str, params: dict | None = None) -> dict:
    """What the action would do to each item, without changing anything. ``ok`` is false for items it would skip."""
    ids = _check(action, item_ids)
    params = params or {}
    rows = []
    for i in ids:
        r = conn.execute("SELECT id, status, kind, domain, snoozed_until, explanation, title, severity FROM review_queue WHERE id = ?", (i,)).fetchone()
        if r is None:
            rows.append({"id": i, "ok": False, "headline": None, "skip": "no such item"})
            continue
        ex = _expl(r)
        head = ex.get("headline") or r["title"]
        offered = {a["id"]: a for a in ex.get("actions", [])}
        if r["status"] != "open":
            rows.append({"id": i, "ok": False, "headline": head, "skip": "already closed"})
        elif not ex:
            rows.append({"id": i, "ok": False, "headline": head, "skip": "not explained yet"})
        elif action not in offered:
            rows.append({"id": i, "ok": False, "headline": head, "skip": f"{action} is not offered for this item"})
        elif action == "dismiss" and not _params_for(action, params, ex).get("reason"):
            rows.append({"id": i, "ok": False, "headline": head, "skip": "needs a dismiss reason"})
        else:
            rows.append({"id": i, "ok": True, "headline": head, "severity": r["severity"], "will": offered[action]["consequence"]})
    ok = sum(1 for r in rows if r["ok"])
    return {"action": action, "count": len(rows), "affected": ok, "skipped": len(rows) - ok, "items": rows}


def apply(conn, item_ids: list[int], action: str, params: dict | None = None, note: str | None = None,
          actor: str = "manual") -> dict:
    """Apply one action to each item in turn under one ``batch_id``. Returns the ids done and the failures."""
    ids = _check(action, item_ids)
    params = params or {}
    batch = uuid.uuid4().hex[:12]
    done, failed = [], []
    for i in ids:
        try:
            row = conn.execute("SELECT explanation FROM review_queue WHERE id = ?", (i,)).fetchone()
            p = _params_for(action, params, _expl(row) if row else {})
            out = service.perform(conn, i, action, p, note, actor, None, batch_id=batch)
            done.append({"id": i, "action_id": out["action_id"]})
        except (service.NotFound, ValueError, Conflict) as exc:
            conn.rollback()
            failed.append({"id": i, "error": str(exc)})
    return {"batch_id": batch, "action": action, "done": done, "failed": failed}


def undo(conn, batch_id: str, actor: str = "manual") -> dict:
    """Undo every live action of a batch, newest first. An item that was touched since (so its action is no longer
    the newest) is reported and left alone."""
    rows = conn.execute("SELECT id FROM review_actions WHERE batch_id = ? AND undone_at IS NULL AND action NOT IN ('undo') "
                        "ORDER BY id DESC", (batch_id,)).fetchall()
    if not rows and not conn.execute("SELECT 1 FROM review_actions WHERE batch_id = ?", (batch_id,)).fetchone():
        raise service.NotFound(f"no bulk batch {batch_id}")
    undone, failed = [], []
    for r in rows:
        try:
            service.undo(conn, r["id"], actor)
            undone.append(r["id"])
        except (service.NotFound, ValueError, Conflict) as exc:
            conn.rollback()
            failed.append({"action_id": r["id"], "error": str(exc)})
    return {"batch_id": batch_id, "undone": len(undone), "failed": failed}
