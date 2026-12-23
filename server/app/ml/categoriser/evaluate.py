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
from ml.categoriser import local, metrics
from ml.categoriser.local import load_rows, row_key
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
VERSION = "3"
HOLDOUT_UNTIL = "2026-12-23"   # the test set is drawn from transactions dated before this
HOLDOUT_FRACTION = 0.2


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


async def ask_llm(llm, rows: list[dict], block, logger=None) -> dict[str, list]:
    """{row key: [category, sub_category, confidence]} for the rows the model answered.

    The same short form, batch size and pair validation as the live flow. ``block`` is the examples text, or a function
    that builds it from the rows in one batch. Stand-in ids are sent, because a bank id is not unique across accounts.
    """
    block_for = block if callable(block) else lambda _rows: block
    by_id = {f"e{i:04d}": row for i, row in enumerate(rows)}
    payload = [prepare_for_llm({**row, "id": short, "is_internal": 0}) for short, row in by_id.items()]
    answers: dict[str, list] = {}
    for number, batch in enumerate(get_batches(payload, BATCH_SIZE), start=1):
        try:
            response = await llm.classify_transactions(batch, block_for([by_id[i["id"]] for i in batch]))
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


def build_report(train: list[dict], test: list[dict], answers: dict | None, *, reviewed: int,
                 similar: dict | None = None) -> dict:
    """``answers`` are OpenAI's with the live flow's examples. ``similar`` are its answers with the most similar past
    transactions, for the rows the new design would send; they are asked in the batches live mode would send."""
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
        on_pi = [(a[1], a[2]) if a else None for a in local.answers(train, test)]
        add("live", "What the live flow does today", [m or p for m, p in zip(live_memory, llm)],
            openai_rows=live_memory.count(None))
        add("llm", "OpenAI prompt alone", llm, openai_rows=len(llm))
        # Every row the new design sends must have an answer with similar examples, else the current prompt's are used.
        complete = similar is not None and all(row_key(r) in similar for r, a in zip(test, on_pi) if not a)
        rest = _llm_predictions(test, similar) if complete else llm
        add("layered", f"New design: memory, then the local model when at least {local.MIN_CONFIDENCE:.0%} sure, "
            "then OpenAI" + (" with similar past transactions" if complete else ""),
            [a or b for a, b in zip(on_pi, rest)], openai_rows=on_pi.count(None))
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

    def similar_block(batch: list[dict]) -> str:
        return format_examples_block(local.similar_examples(train, batch), "OWNER'S SIMILAR PAST TRANSACTIONS")

    async def answers_for(cache: dict, signature: str, examples, wanted: list[dict]) -> tuple[dict, int]:
        """The cached answers for one way of picking examples, asking OpenAI for the missing ones on a paid run."""
        if not run_llm:
            return cache, 0
        kept = dict(cache.get("answers") or {}) if cache.get("signature") == signature else {}
        missing = [r for r in wanted if row_key(r) not in kept]
        new = await ask_llm(llm, missing, examples, logger) if missing else {}
        if new:   # a run that got nothing back leaves the earlier answers alone
            cache = {"signature": signature, "model": llm_model, "answers": {**kept, **new},
                     "asked_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")}
        return cache, len(new)

    hard = [r for r, a in zip(test, local.answers(train, test)) if not a]   # what the new design sends to OpenAI
    signature = llm_signature(llm, llm_model, block)
    similar_signature = llm_signature(llm, llm_model, "".join(map(similar_block, get_batches(hard, BATCH_SIZE))))
    cache, asked = await answers_for(previous.get("llm") or {}, signature, block, test)
    similar, asked_similar = await answers_for(previous.get("similar") or {}, similar_signature, similar_block, hard)

    answers, closest = cache.get("answers") or {}, similar.get("answers") or {}
    answered = sum(row_key(r) in answers for r in test)
    answered_similar = sum(row_key(r) in closest for r in hard)

    report = build_report(train, test, answers if answered else None, reviewed=len(rows),
                          similar=closest or None)
    report["llm"] = {"model": cache.get("model", llm_model), "answered": answered, "asked_this_run": asked + asked_similar,
                     "answered_similar": answered_similar, "sent_similar": len(hard), "asked_at": cache.get("asked_at")}
    if (answered and cache.get("signature") != signature) or (answered_similar and similar.get("signature") != similar_signature):
        report["llm"]["note"] = ("The model, prompt or examples have changed since OpenAI was last asked. "
                                 "Run the flow with run_llm to measure the current ones.")
    params = {"holdout": frozen}
    if cache:
        params["llm"] = cache
    if similar:
        params["similar"] = similar
    return report, params
