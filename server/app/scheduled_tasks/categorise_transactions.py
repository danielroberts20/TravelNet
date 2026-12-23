import asyncio
import math
from datetime import datetime, timezone

from prefect import flow, get_run_logger, task

from config import general
from config.editable import load_overrides
from config.general import TRANSACTION_SUBCATEGORIES
from database.connection import get_conn
from database.review import category_scan
from database.transaction.aliases import table as aliases_table
from database.transaction.decisions import DecisionRecord, table as decisions_table
from database.transaction.feedback import table as feedback_table, normalise_merchant
from llm.provider.openai import OpenAIProvider
from ml.categoriser import local
from notifications import notify_on_completion, log_on_success, record_flow_result

BATCH_SIZE = 30
MINIMUM_CONFIDENCE = 0.5
MAX_EXAMPLES = 20   # the owner's corrections shown to the model in every batch

def prepare_for_llm(tx):
    # Mapping of long DB keys to short LLM-friendly keys
    mapping = {
        'id': 'id',
        'source': 'src',
        'currency': 'cur',
        'amount': 'amt',
        'description': 'desc',
        'merchant': 'merch',
        'payee': 'payee',
        'transaction_type': 'type',
        'transaction_detail': 'det',
        'is_internal': 'internal'
    }

    # Create new dict with shortened keys, only if value exists and isn't 0/None
    # Note: we keep 'amt' even if 0, and 'internal' only if it's 1
    return {
        mapping[k]: v for k, v in tx.items()
        if k in mapping and (k == 'amount' or v not in [None, 0, 0.0, ""])
    }


def get_batches(items, batch_size: int = BATCH_SIZE):
    """Yield successive n-sized chunks from items."""
    for i in range(0, len(items), batch_size):
        yield items[i : i + batch_size]

VALID_PAIRS = {
    (cat, sub)
    for cat, subs in TRANSACTION_SUBCATEGORIES.items()
    for sub in subs
}

def validate_classifications(classified_data: list[dict]) -> tuple[list, list]:
    valid, rejected = [], []
    for item in classified_data:
        pair = (item.get('category'), item.get('sub_category'))
        if pair in VALID_PAIRS:
            valid.append(item)
        else:
            item['category'] = 'Miscellaneous'
            item['sub_category'] = 'Uncategorised'
            item['confidence'] = 0.0
            rejected.append(item)
    return valid, rejected


def format_examples_block(examples: list[dict], title: str = "OWNER'S PAST CORRECTIONS") -> str:
    """The owner's past answers as a prompt section, or "" when there are none.

    Each example is shown in the same short keys the model sees for real transactions, so it can match them up.
    Only the sign of the amount is given: the direction matters (Friends & Family sent vs received), the size does not.
    """
    if not examples:
        return ""
    lines = []
    for ex in examples:
        shown = prepare_for_llm({
            'currency': ex.get('currency'),
            'description': ex.get('description'),
            'merchant': ex.get('merchant'),
            'payee': ex.get('payee'),
            'transaction_type': ex.get('transaction_type'),
            'transaction_detail': ex.get('transaction_detail'),
            'amount': -1 if (ex.get('amount') or 0) < 0 else 1,
        })
        lines.append(f'{shown} -> category: {ex["category"]}, sub_category: {ex["sub_category"]}')
    return (
        f"### {title}\n"
        "These are real transactions the owner has already checked, and the answer they chose. "
        "Treat them as authoritative: when a transaction below is the same merchant or the same kind of purchase, "
        "give the same category and sub_category. (`amt` is only -1 for money out and 1 for money in here.)\n\n"
        + "\n".join(lines)
        + "\n"
    )


def split_known_merchants(transactions: list[dict], known: dict) -> tuple[list[dict], list[dict]]:
    """Answer transactions whose merchant the owner has already decided; return (answered, still_to_ask).

    An answered row gets confidence 1.0, like a row the owner reviewed by hand. Money in and money out are matched
    separately because the right category can depend on direction.
    """
    answered, remaining = [], []
    for tx in transactions:
        merchant = normalise_merchant(tx.get('merchant'))
        sign = -1 if (tx.get('amount') or 0) < 0 else 1
        pair = known.get((merchant, sign)) if merchant else None
        if pair and pair in VALID_PAIRS:
            answered.append({
                'id': tx['id'], 'src': tx['source'], 'cur': tx['currency'],
                'category': pair[0], 'sub_category': pair[1], 'confidence': 1.0, 'step': local.MEMORY,
            })
        else:
            remaining.append(tx)
    return answered, remaining

def examples_for(train: list[dict], batch: list[dict], fallback: str, logger) -> str:
    """The examples section for one batch: the reviewed transactions most like it, or ``fallback`` if that fails."""
    try:
        return format_examples_block(local.similar_examples(train, batch), "OWNER'S SIMILAR PAST TRANSACTIONS") or fallback
    except Exception as e:
        logger.warning(f"Similar examples could not be picked, using the latest corrections: {e}")
        return fallback


def local_proposals(transactions: list[dict], logger) -> dict[tuple, tuple]:
    """{(id, source, currency): (step, (category, sub_category), confidence)} from the steps that run on the Pi.

    A failure is logged and gives no proposals: categorisation then carries on as it would without them.
    """
    try:
        train = local.load_rows(get_conn(read_only=True))
        found = local.answers(train, transactions)
    except Exception as e:
        logger.warning(f"The local categoriser steps failed and were skipped: {e}")
        return {}
    return {
        (tx['id'], tx['source'], tx['currency']): answer
        for tx, answer in zip(transactions, found) if answer and answer[1] in VALID_PAIRS
    }


def split_local(transactions: list[dict], proposals: dict) -> tuple[list[dict], list[dict]]:
    """Answer the rows the local steps are sure of (live mode); return (answered, still_to_ask)."""
    answered, remaining = [], []
    for tx in transactions:
        found = proposals.get((tx['id'], tx['source'], tx['currency']))
        if found:
            step, (category, sub_category), confidence = found
            answered.append({'id': tx['id'], 'src': tx['source'], 'cur': tx['currency'], 'category': category,
                             'sub_category': sub_category, 'confidence': confidence, 'step': step})
        else:
            remaining.append(tx)
    return answered, remaining


@task
def categorise_internal_transactions():
    conn = get_conn()
    with conn:
        conn.execute("""
            UPDATE transactions
            SET category = 'Transfers',
                sub_category = 'Currency Conversion',
                confidence = 1.0
            WHERE is_internal = 1
            AND transaction_detail = 'EXCHANGE'
            AND category IS NULL
        """)
        conn.execute("""
            UPDATE transactions
            SET category = 'Transfers',
                sub_category = 'Internal Transfer',
                confidence = 1.0
            WHERE is_internal = 1
            AND (transaction_detail != 'EXCHANGE' OR transaction_detail IS NULL)
            AND category IS NULL
        """)
@task
def get_uncategorised_transactions():
    conn = get_conn(read_only=True)
    # COALESCE: Wise rows have no state at all (NULL), and NULL != 'PENDING' is NULL, not true, so without it
    # every Wise transaction was skipped here and never categorised.
    rows = conn.execute("""
        SELECT id, source, bank, amount,
            currency, description, payee,
            payment_reference, payer, fees, merchant,
            is_internal, is_interest, transaction_type,
            transaction_detail, timestamp
        FROM transactions
        WHERE is_internal = 0 AND
        COALESCE(state, '') != 'PENDING' AND
        (category IS NULL OR confidence <= ?);""", (MINIMUM_CONFIDENCE,)).fetchall()
    transactions = []
    for row in rows:
        transactions.append(dict(**row))
    return transactions

@task
def update_transaction_categories(classified_data, run_at: str, mode: str, proposals: dict):
    """Write the categories, and in the same transaction record what each row held before (for undo)."""
    logger = get_run_logger()
    conn = get_conn()
    written = 0
    with conn:
        for item in classified_data:
            key = (item.get('id'), item.get('src'), item.get('cur'))
            before = conn.execute(
                "SELECT category, sub_category, confidence FROM transactions "
                "WHERE id = ? AND source = ? AND currency = ?", key).fetchone()
            if before is None:
                continue
            answer = (item.get('category'), item.get('sub_category'), item.get('confidence'))
            conn.execute(
                "UPDATE transactions SET category = ?, sub_category = ?, confidence = ? "
                "WHERE id = ? AND source = ? AND currency = ?", (*answer, *key))
            step, pair, sure = proposals.get(key) or (None, (None, None), None)
            decisions_table.insert(DecisionRecord(
                run_at, *key, mode, item.get('step', 'openai'), *answer,
                before['category'], before['sub_category'], before['confidence'], step, *pair, sure), conn)
            written += 1

    logger.info(f"Successfully updated {written} transactions.")
    return written


@flow(name="Categorise Transactions", on_failure=[notify_on_completion], on_crashed=[notify_on_completion], on_completion=[log_on_success])
async def categorise_transactions_flow():
    logger = get_run_logger()

    load_overrides()   # the mode is set from the Dashboard; a flow process only sees it after loading it
    mode = general.CATEGORISER_MODE if general.CATEGORISER_MODE in ("shadow", "live") else "off"
    run_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    llm = OpenAIProvider()

    categorise_internal_transactions()
    transactions = get_uncategorised_transactions()
    proposals = local_proposals(transactions, logger) if mode != "off" and transactions else {}

    # Rows that can be answered without the model are answered first; the rest of the batch sees the owner's recent
    # corrections as examples. Only in live mode do the local steps decide anything; in shadow they are just recorded.
    known_txns = 0
    written: list[dict] = []
    if mode == "live" and proposals:
        answered, transactions = split_local(transactions, proposals)
    else:
        answered, transactions = split_known_merchants(transactions, feedback_table.known_merchants())
    if answered:
        known_txns = update_transaction_categories(answered, run_at, mode, proposals)
        written += answered
        logger.info(f"{known_txns} transactions answered without the model.")
    examples_block = format_examples_block(feedback_table.examples(MAX_EXAMPLES))
    # In live mode each batch instead sees the reviewed transactions most like it.
    reviewed = local.load_rows(get_conn(read_only=True)) if mode == "live" and transactions else []

    total_batches = math.ceil(len(transactions) / BATCH_SIZE)
    valid_txns = 0
    reject_txns = 0
    for i, rows in enumerate(get_batches(transactions, BATCH_SIZE)):
        batch = list(map(prepare_for_llm, rows))
        block = examples_for(reviewed, rows, examples_block, logger) if reviewed else examples_block
        try:
            llm_response = await llm.classify_transactions(batch, block)
            batch_data = llm_response.get("contents", [])

            sent_ids = {tx['id'] for tx in batch}
            returned_ids = {item['id'] for item in batch_data}
            missing = sent_ids - returned_ids
            if missing:
                logger.warning(f"Batch {i+1}: LLM returned {len(batch_data)}/{len(batch)} results. Missing IDs: {missing}")

            if isinstance(batch_data, list) and "error" not in llm_response:
                logger.info(f"Succesfully categorised batch {i+1}/{total_batches}")
            else:
                logger.warning(f"Warning, batch failed to parse: {llm_response.get('error', 'Unknown error')}")
                continue

            valid, rejected = validate_classifications(batch_data)
            if rejected:
                logger.warning(f"Some transactions produced invalid category-subcategory pairs.")
                reject_txns += update_transaction_categories(rejected, run_at, mode, proposals)
                written += rejected
            valid_txns += update_transaction_categories(valid, run_at, mode, proposals)
            written += valid

        except Exception as e:
            logger.error(f"Batch {i+1} LLM call failed: {e}")
            continue
    # Give new transactions the owner's friendly names and places, and flag unusual amounts for review. A failure
    # here is logged and must not fail the categorisation that has already happened.
    try:
        named = aliases_table.apply_rules()
        logger.info(f"Name rules: {named['applied']} transactions named, {named['flagged']} flagged for review.")
    except Exception as e:
        logger.warning(f"Name rules could not be applied: {e}")
        named = {"applied": 0, "flagged": 0}
    # Rows nobody is sure about go to Review. Like the name rules, a failure here must not fail the run.
    try:
        with get_conn() as conn:
            unsure = category_scan.raise_unsure(
                conn, [(i.get('id'), i.get('src'), i.get('cur')) for i in written], general.CATEGORY_REVIEW_BELOW)
        logger.info(f"{unsure} unsure transactions sent to Review.")
    except Exception as e:
        logger.warning(f"Unsure transactions could not be sent to Review: {e}")
        unsure = 0
    result = {"categorised": valid_txns, "rejected": reject_txns, "from_known_merchants": known_txns,
              "mode": mode, "local_answers": len(proposals),
              "named": named["applied"], "flagged": named["flagged"], "sent_to_review": unsure}
    record_flow_result(result)
    return result
