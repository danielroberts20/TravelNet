"""
ml/categoriser/evaluate.py
~~~~~~~~~~~~~~~~~~~~~~~~~~
How good is transaction categorisation, measured against the owner's reviews?

A fixed test set (the newest fifth of the rows reviewed up to HOLDOUT_UNTIL) is scored under several methods: what the
live flow does, the OpenAI prompt alone, merchant memory and a small local model. Every method learns only from rows
older than the test set. Nothing here changes a transaction.

One run is one row in ``ml_runs`` (model ``categoriser_eval``):
  notes        the report: counts, scores and category names only, safe for the Dashboard to show
  params_json  the frozen test set and the cached OpenAI answers, so later runs cost nothing
"""

import hashlib
import json
import sqlite3
from datetime import datetime, timezone

from database.transaction.feedback import VERDICT_CORRECTED, spread_by_category
from database.transaction.states import NOT_SPENT
from ml.categoriser import metrics
from ml.categoriser.models import label, memory_predict, model_predict, name_key
from scheduled_tasks.categorise_transactions import (
    BATCH_SIZE,
    MAX_EXAMPLES,
    format_examples_block,
    get_batches,
    prepare_for_llm,
    validate_classifications,
)

MODEL_NAME = "categoriser_eval"
VERSION = "1"
HOLDOUT_UNTIL = "2026-12-23"   # the test set is drawn from transactions dated before this
HOLDOUT_FRACTION = 0.2
HANDOVER = 0.5                 # planned design: below this the local model passes a row to OpenAI

_UNUSABLE_STATES = ("PENDING", *NOT_SPENT)


def row_key(row: dict) -> str:
    return f"{row['id']}|{row['source']}|{row['currency']}"


def load_rows(conn: sqlite3.Connection) -> list[dict]:
    """Every reviewed transaction that counts as spend or income, oldest first, with the owner's answer."""
    marks = ",".join("?" * len(_UNUSABLE_STATES))
    rows = conn.execute(
        f"""
        SELECT t.id, t.source, t.currency, t.timestamp, t.amount, t.merchant, t.payee, t.description,
               t.transaction_type, t.transaction_detail, f.category, f.sub_category, f.verdict, f.reviewed_at,
               f.original_category, f.original_sub_category, f.original_confidence
        FROM category_feedback f
        JOIN transactions t ON t.id = f.id AND t.source = f.source AND t.currency = f.currency
        WHERE t.is_internal = 0 AND COALESCE(t.state, '') NOT IN ({marks})
        ORDER BY t.timestamp, t.id, t.source, t.currency
        """,
        _UNUSABLE_STATES,
    ).fetchall()
    return [dict(r) for r in rows]


def split(rows: list[dict], frozen: list[str] | None = None) -> tuple[list[dict], list[dict], list[str]]:
    """(training rows, test rows, test keys). ``frozen`` is the test set of an earlier run, which is kept for good.

    Training rows are those dated before the earliest test row, so no method sees the future.
    """
    if not frozen:
        pool = [r for r in rows if r["timestamp"] < HOLDOUT_UNTIL]
        frozen = [row_key(r) for r in pool[int(len(pool) * (1 - HOLDOUT_FRACTION)):]]
    keys = set(frozen)
    test = [r for r in rows if row_key(r) in keys]
    if not test:
        return [], [], frozen
    start = min(r["timestamp"] for r in test)
    train = [r for r in rows if r["timestamp"] < start and row_key(r) not in keys]
    return train, test, frozen


def examples_block(train: list[dict]) -> str:
    """The corrections the live prompt would show, taken from the training rows only."""
    corrections = sorted((r for r in train if r["verdict"] == VERDICT_CORRECTED),
                         key=lambda r: r["reviewed_at"], reverse=True)
    return format_examples_block(spread_by_category(corrections, MAX_EXAMPLES))


def llm_signature(llm, model: str, block: str) -> str:
    """Changes when the model, the prompt or the examples change, so stale cached answers are never reused."""
    return hashlib.sha256(f"{model}\n{llm.build_transaction_prompt(block)}".encode()).hexdigest()[:16]


async def ask_llm(llm, rows: list[dict], block: str, logger=None) -> dict[str, list]:
    """{row key: [category, sub_category, confidence]} for the rows the model answered.

    The same short form, batch size and pair validation as the live flow. Stand-in ids are sent, because a bank id
    is not unique across accounts.
    """
    by_id = {f"e{i:04d}": row for i, row in enumerate(rows)}
    payload = [prepare_for_llm({**row, "id": short, "is_internal": 0}) for short, row in by_id.items()]
    answers: dict[str, list] = {}
    for number, batch in enumerate(get_batches(payload, BATCH_SIZE), start=1):
        try:
            response = await llm.classify_transactions(batch, block)
            if logger and "error" in response:
                logger.warning(f"Evaluation batch {number} could not be read: {response['error']}")
            items = [i for i in response.get("contents", []) if i.get("id") in by_id]
            valid, rejected = validate_classifications(items)
        except Exception as e:
            if logger:
                logger.warning(f"Evaluation batch {number} failed: {e}")
            continue
        for item in valid + rejected:
            answers[row_key(by_id[item["id"]])] = [item["category"], item["sub_category"], item.get("confidence")]
    return answers


def _llm_predictions(test: list[dict], answers: dict) -> list:
    out = []
    for row in test:
        answer = answers.get(row_key(row))
        if answer is None:
            out.append(None)
            continue
        category, sub_category, confidence = answer
        out.append(((category, sub_category), confidence if isinstance(confidence, (int, float)) else None))
    return out


def _sure(predictions: list) -> list:
    """Memory answers as the live flow stores them: confidence 1.0."""
    return [(p[0], 1.0) if p else None for p in predictions]


def build_report(train: list[dict], test: list[dict], answers: dict | None, *, reviewed: int) -> dict:
    truth = [label(r) for r in test]
    known = {name_key(r) for r in train}
    unseen = [i for i, r in enumerate(test) if name_key(r) not in known]
    live_memory = _sure(memory_predict(train, test, merchant_only=True))
    memory = _sure(memory_predict(train, test))
    model = model_predict(train, test)
    llm = _llm_predictions(test, answers) if answers else None

    methods = []

    def add(key: str, name: str, predictions: list, openai_rows: int = 0):
        """``openai_rows`` is how many of the test rows this method would have sent to OpenAI."""
        methods.append({"key": key, "name": name, "openai_share": round(openai_rows / len(truth), 4),
                        **metrics.score(predictions, truth),
                        "new_names": metrics.accuracy_on(predictions, truth, unseen)})

    if llm:
        local = [m or (p if p and p[1] >= HANDOVER else None) for m, p in zip(memory, model)]
        add("live", "What the live flow does today", [m or p for m, p in zip(live_memory, llm)],
            openai_rows=live_memory.count(None))
        add("llm", "OpenAI prompt alone", llm, openai_rows=len(llm))
        add("layered", "Planned design: memory, then the local model when at least 50% sure, then OpenAI",
            [a or b for a, b in zip(local, llm)], openai_rows=local.count(None))
    add("first_guess", "Stored first guesses (older prompts and category list)", [
        ((r["original_category"], r["original_sub_category"]), r["original_confidence"])
        if r["original_category"] else None for r in test])
    add("memory_live", "Merchant memory as it is today", live_memory)
    add("memory", "Merchant memory, using payee or description too", memory)
    add("model", "Small local model", model)
    add("memory_model", "Memory first, then the local model", [m or p for m, p in zip(memory, model)])

    return {
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "holdout": {
            "n": len(test),
            "from": min(r["timestamp"] for r in test)[:10],
            "to": max(r["timestamp"] for r in test)[:10],
            "trained_on": len(train),
            "reviewed": reviewed,
            "new_names": len(unseen),
        },
        "methods": methods,
    }


def latest_params(conn: sqlite3.Connection) -> dict:
    row = conn.execute(
        "SELECT params_json FROM ml_runs WHERE model = ? AND status = 'success' ORDER BY id DESC LIMIT 1",
        (MODEL_NAME,),
    ).fetchone()
    return json.loads(row[0] or "{}") if row else {}


def save_report(conn: sqlite3.Connection, report: dict, params: dict, started_at: str) -> int:
    cur = conn.execute(
        "INSERT INTO ml_runs (model, version, status, compute_host, started_at, finished_at, params_json, notes) "
        "VALUES (?, ?, 'success', 'local', ?, ?, ?, ?)",
        (MODEL_NAME, VERSION, started_at, report["generated_at"],
         json.dumps(params, sort_keys=True), json.dumps(report)),
    )
    return int(cur.lastrowid)


async def evaluate(rows: list[dict], previous: dict, *, llm, llm_model: str, run_llm: bool = False,
                   logger=None) -> tuple[dict | None, dict]:
    """(report, params to store). The report is None when there is nothing reviewed to test on.

    OpenAI is only called when ``run_llm`` is set. A run without it reuses the last answers, even if a review, the
    prompt or the model has changed since (the report then says so): otherwise editing one old review would drop the
    OpenAI rows from every weekly report until someone paid to ask again.
    """
    train, test, frozen = split(rows, previous.get("holdout"))
    if not test:
        return None, previous
    block = examples_block(train)
    signature = llm_signature(llm, llm_model, block)
    cache = previous.get("llm") or {}
    asked = 0
    if run_llm:
        kept = dict(cache.get("answers") or {}) if cache.get("signature") == signature else {}
        missing = [r for r in test if row_key(r) not in kept]
        new = await ask_llm(llm, missing, block, logger) if missing else {}
        asked = len(new)
        if new:   # a run that got nothing back leaves the earlier answers alone
            cache = {"signature": signature, "model": llm_model, "answers": {**kept, **new},
                     "asked_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")}
    answers = cache.get("answers") or {}
    answered = sum(row_key(r) in answers for r in test)

    report = build_report(train, test, answers if answered else None, reviewed=len(rows))
    report["llm"] = {"model": cache.get("model", llm_model), "answered": answered, "asked_this_run": asked,
                     "asked_at": cache.get("asked_at")}
    if answered and cache.get("signature") != signature:
        report["llm"]["note"] = ("The model, prompt or examples have changed since OpenAI was last asked. "
                                 "Run the flow with run_llm to measure the current ones.")
    params = {"holdout": frozen}
    if cache:
        params["llm"] = cache
    return report, params
