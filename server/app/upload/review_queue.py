"""
upload/review_queue.py
~~~~~~~~~~~~~~~~~~~~~~
Routes behind the hubs' Review tabs, mounted at /upload/review-queue.

    GET  ?domain=&kind=&status=open&limit=&offset=   list items (status "all" lists every state)
    GET  /counts                                      open items per domain and kind
    POST /{id}/resolve   body {"resolution": "..."}   the owner dealt with it
    POST /{id}/dismiss   body {"resolution": "..."}   not a problem; the finder will not raise it again
    POST /{id}/reopen                                  put a closed item back
    POST /scan/location                                run the Location finders now (unnamed places, GPS jumps)
    POST /scan/health                                  run the Health finders now (implausible heart rate, overlapping sleep)

The review overhaul adds (docs: Review, how it works):

    GET  ?order=severity&snoozed=hide|only|show        severity order puts money at stake first, "ask me later" last
    GET  /{id}                                         the item with its explanation, suggestion, offered actions, history
    POST /{id}/action  body {"action", "params", "note"}  accept_api, accept_statement, edit, dismiss, snooze, ask_later
    POST /actions/{action_id}/undo                     reverse the newest live action on an item
    GET  /recent?domain=&limit=                        the newest answers on one hub, each with whether it can be undone
    POST /category-answers/{id}/undo                   reverse one category spot check answer
    POST /explain/backfill                             explain open items that have no explanation yet

Phase 3 adds groups and bulk apply (accept_api, accept_statement, dismiss, snooze, ask_later; never edit):

    GET  /groups?domain=finance                        open items grouped by pattern (groups of one are only counted)
    POST /bulk/preview body {item_ids, action, params} what the action would do to each item; changes nothing
    POST /bulk/apply   body {item_ids, action, params, note}  apply it to each under one batch id
    POST /bulk/{batch_id}/undo                         undo every live action of a batch, newest first

Phase 4 adds opt-in rules (a rule is only made when the owner presses Create) and the Auto-handled log:

    GET  /rules                                        every rule, with its plain-words description, hits and state
    POST /rules/preview body {group_key, action, params, merchant, max_severity}   how many open items it would cover
    POST /rules        body {... , name, apply_now}    create one (actions: dismiss, accept_api, accept_statement, snooze)
    POST /rules/{id}   body {enabled?, name?, max_severity?}   switch it on or off, rename it, change its money cap
    GET  /auto-handled?days=7                          what rules and the reconcile run closed without a person
    POST /{id}/action and /bulk/apply return a rule_offer when the same decision has now been made three times by hand

Items are raised by finders (flows and routes) through ``database.review.queue``, never through these routes.
"""

import logging

from auth import require_upload_token
from database.connection import backup_db, get_conn
from database.review import bulk, category_scan, health_scan, history, location_scan, place_refresh, rules, service, sub_place_scan
from database.review.registry import Conflict
from database.review.queue import DOMAINS, STATUS_DISMISSED, STATUS_RESOLVED, table as queue
from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Query  # type: ignore
from pydantic import BaseModel  # type: ignore

router = APIRouter()
logger = logging.getLogger(__name__)

STATUSES = ("open", "resolved", "dismissed", "all")


class CloseRequest(BaseModel):
    resolution: str | None = None


class BulkRequest(BaseModel):
    item_ids: list[int]
    action: str
    params: dict | None = None
    note: str | None = None


class RuleRequest(BaseModel):
    group_key: str
    action: str
    params: dict | None = None
    merchant: str | None = None
    max_severity: float | None = rules.DEFAULT_MAX_SEVERITY
    name: str | None = None
    apply_now: bool = False


class RuleUpdate(BaseModel):
    enabled: bool | None = None
    name: str | None = None
    max_severity: float | None = None
    clear_cap: bool = False


class ActionRequest(BaseModel):
    action: str
    params: dict | None = None
    note: str | None = None
    expected: str | None = None     # hash of the explanation on screen


def _run(fn, *args, **kwargs):
    """Call a service function on its own connection and map its errors to HTTP codes."""
    with get_conn() as conn:
        try:
            return fn(conn, *args, **kwargs)
        except service.NotFound as exc:
            raise HTTPException(status_code=404, detail=str(exc))
        except Conflict as exc:
            raise HTTPException(status_code=409, detail=str(exc))
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc))


@router.get("", dependencies=[Depends(require_upload_token)])
def list_items(
    domain: str | None = Query(None),
    kind: str | None = Query(None, max_length=64),
    status: str = Query("open"),
    limit: int = Query(100, ge=1, le=500),
    offset: int = Query(0, ge=0),
    order: str = Query("created"),
    snoozed: str = Query("hide"),
):
    if domain is not None and domain not in DOMAINS:
        raise HTTPException(status_code=400, detail=f"domain must be one of {', '.join(DOMAINS)}")
    if status not in STATUSES:
        raise HTTPException(status_code=400, detail=f"status must be one of {', '.join(STATUSES)}")
    if order not in ("created", "severity"):
        raise HTTPException(status_code=400, detail="order must be created or severity")
    if snoozed not in ("hide", "only", "show"):
        raise HTTPException(status_code=400, detail="snoozed must be hide, only or show")
    with get_conn() as conn:
        service.wake_snoozed(conn)
        updating = domain == "location" and place_refresh.updating(conn)
    return {"items": queue.list(domain, kind, None if status == "all" else status, limit, offset, order, snoozed),
            "updating": updating}


@router.get("/counts", dependencies=[Depends(require_upload_token)])
def counts():
    return queue.counts()


def _close(item_id: int, status: str, body: CloseRequest):
    resolution = (body.resolution or "").strip()[:500] or None
    with get_conn() as conn:
        before = conn.execute("SELECT * FROM review_queue WHERE id = ?", (item_id,)).fetchone()
    item = queue.close(item_id, status, resolution)
    if item is None:
        raise HTTPException(status_code=404, detail="No such review item")
    with get_conn() as conn:
        service.log_legacy(conn, item_id, "resolve" if status == STATUS_RESOLVED else "dismiss", dict(before), item, resolution)
    logger.info("Review item %s: %s %s", item_id, item["kind"], status)
    return item


@router.post("/{item_id}/resolve", dependencies=[Depends(require_upload_token)])
def resolve(item_id: int, body: CloseRequest | None = None):
    return _close(item_id, STATUS_RESOLVED, body or CloseRequest())


@router.post("/{item_id}/dismiss", dependencies=[Depends(require_upload_token)])
def dismiss(item_id: int, body: CloseRequest | None = None):
    return _close(item_id, STATUS_DISMISSED, body or CloseRequest())


@router.post("/{item_id}/reopen", dependencies=[Depends(require_upload_token)])
def reopen(item_id: int):
    with get_conn() as conn:
        before = conn.execute("SELECT * FROM review_queue WHERE id = ?", (item_id,)).fetchone()
    item = queue.reopen(item_id)
    if item is None:
        raise HTTPException(status_code=404, detail="No such review item")
    with get_conn() as conn:
        service.log_legacy(conn, item_id, "reopen", dict(before), item, None)
    return item


def _offer(item_id: int):
    """The "Always do this?" offer after a decision by hand, or None. Never fails the action it follows."""
    try:
        with get_conn() as conn:
            return rules.offer(conn, item_id)
    except Exception:
        logger.exception("could not build a rule offer for review item %s", item_id)
        return None


@router.get("/recent", dependencies=[Depends(require_upload_token)])
def recent_actions(domain: str = Query(...), limit: int = Query(20, ge=1, le=5000)):
    """The newest answers on one hub (finance includes the category spot check), each with whether it can be undone."""
    if domain not in DOMAINS:
        raise HTTPException(status_code=400, detail=f"domain must be one of {', '.join(DOMAINS)}")
    return _run(history.recent, domain, limit)


@router.post("/category-answers/{answer_id}/undo", dependencies=[Depends(require_upload_token)])
def undo_category_answer(answer_id: int):
    out = _run(history.undo_category_answer, answer_id)
    logger.info("Category spot check answer %s undone", answer_id)
    return out


@router.get("/rules", dependencies=[Depends(require_upload_token)])
def rules_list():
    return {"rules": _run(lambda conn: rules.list_rules(conn))}


@router.post("/rules/preview", dependencies=[Depends(require_upload_token)])
def rules_preview(body: RuleRequest):
    """How many open items the rule would cover right now. Changes nothing."""
    return _run(rules.preview, body.model_dump())


@router.post("/rules", dependencies=[Depends(require_upload_token)])
def rules_create(body: RuleRequest):
    """Make a rule. Only called when the owner presses Create; ``apply_now`` also handles the items open now."""
    out = _run(rules.create, body.model_dump())
    logger.info("Review rule %s created (%d open items handled now)", out["rule"]["id"], out["applied"])
    return out


@router.post("/rules/{rule_id}", dependencies=[Depends(require_upload_token)])
def rules_update(rule_id: int, body: RuleUpdate):
    changes = {k: v for k, v in body.model_dump().items() if v is not None and k != "clear_cap"}
    if body.clear_cap:
        changes["max_severity"] = None
    return _run(rules.update, rule_id, changes)


@router.get("/auto-handled", dependencies=[Depends(require_upload_token)])
def auto_handled(days: int = Query(7, ge=1, le=365), limit: int = Query(200, ge=1, le=1000)):
    """Items a rule or the reconcile run closed without a person, newest first (rule ones can be undone)."""
    return _run(rules.auto_handled, days, limit)


@router.get("/groups", dependencies=[Depends(require_upload_token)])
def item_groups(domain: str = "finance"):
    """Open, unsnoozed items that share a pattern and a suggested action, biggest money first."""
    if domain not in DOMAINS:
        raise HTTPException(status_code=400, detail=f"unknown domain {domain!r}")
    return _run(bulk.groups, domain)


@router.post("/bulk/preview", dependencies=[Depends(require_upload_token)])
def bulk_preview(body: BulkRequest):
    """What the action would do to each item. Changes nothing."""
    return _run(bulk.preview, body.item_ids, body.action, body.params)


@router.post("/bulk/apply", dependencies=[Depends(require_upload_token)])
def bulk_apply(body: BulkRequest):
    """Apply one action to each item (never ``edit``). A row that fails is reported; the rest still go through."""
    out = _run(bulk.apply, body.item_ids, body.action, body.params, body.note)
    out["rule_offer"] = _offer(out["done"][0]["id"]) if out["done"] else None
    logger.info("Review bulk %s: %s on %d items (%d failed)", out["batch_id"], body.action, len(out["done"]), len(out["failed"]))
    return out


@router.post("/bulk/{batch_id}/undo", dependencies=[Depends(require_upload_token)])
def bulk_undo(batch_id: str):
    out = _run(bulk.undo, batch_id)
    logger.info("Review bulk %s undone (%d actions)", batch_id, out["undone"])
    return out


@router.get("/{item_id}", dependencies=[Depends(require_upload_token)])
def item_detail(item_id: int):
    """One item with its stored explanation (rebuilt when the underlying rows changed), actions and history."""
    return _run(service.detail, item_id)


@router.post("/{item_id}/action", dependencies=[Depends(require_upload_token)])
def item_action(item_id: int, body: ActionRequest):
    """Run one action. ``edit`` writes to a ledger row, so it takes a database snapshot first."""
    out = _run(service.perform, item_id, body.action, body.params, body.note, "manual", lambda: backup_db(prefix="review_edit"),
               expected=body.expected)
    out["rule_offer"] = _offer(item_id)
    logger.info("Review item %s: action %s (action id %s)", item_id, body.action, out["action_id"])
    return out


@router.post("/actions/{action_id}/undo", dependencies=[Depends(require_upload_token)])
def action_undo(action_id: int):
    out = _run(service.undo, action_id)
    logger.info("Review action %s undone", action_id)
    return out


@router.post("/explain/backfill", dependencies=[Depends(require_upload_token)])
def explain_backfill(refresh: bool = Query(False)):
    """Explain every open item that has no explanation yet (``refresh=true``: rebuild them all). Writes only to the review queue."""
    return _run(service.backfill, 500, refresh)


@router.post("/scan/{domain}", dependencies=[Depends(require_upload_token)])
def scan(domain: str, background: BackgroundTasks, limit: int = Query(category_scan.DEFAULT_LIMIT, ge=1, le=category_scan.MAX_LIMIT)):
    """Run a domain's finders on demand. Finance raises items as it categorises, so only Location and Health have a scan;
    ``categories`` tops the category spot check up to ``limit`` open items."""
    if domain == "location":
        background.add_task(sub_place_scan.scan)      # reads every visit, so it finishes after the reply
        return location_scan.scan()
    if domain == "health":
        return health_scan.scan()
    if domain == "categories":
        return category_scan.scan(limit)
    raise HTTPException(status_code=400, detail="Only the location, health and categories scans exist")
