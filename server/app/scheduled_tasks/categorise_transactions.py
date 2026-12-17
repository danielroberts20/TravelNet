import asyncio
import math

from prefect import flow, get_run_logger, task

from config.general import TRANSACTION_SUBCATEGORIES
from database.connection import get_conn
from database.transaction.aliases import table as aliases_table
from database.transaction.feedback import table as feedback_table, normalise_merchant
from llm.provider.openai import OpenAIProvider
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


def format_examples_block(examples: list[dict]) -> str:
    """The owner's past corrections as a prompt section, or "" when there are none.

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
        "### OWNER'S PAST CORRECTIONS\n"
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
                'category': pair[0], 'sub_category': pair[1], 'confidence': 1.0,
            })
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
            transaction_detail
        FROM transactions
        WHERE is_internal = 0 AND
        COALESCE(state, '') != 'PENDING' AND
        (category IS NULL OR confidence <= ?);""", (MINIMUM_CONFIDENCE,)).fetchall()
    transactions = []
    for row in rows:
        transactions.append(dict(**row))
    return transactions

@task
def update_transaction_categories(classified_data):
    # Prepare the data: we need to flatten the nested dicts into a list of tuples
    # Format: (category, sub_category, transaction_id)
    logger = get_run_logger()
    conn = get_conn()
    update_payload = [
        (
            item.get('category'),
            item.get('sub_category', None),
            item.get('confidence'),
            item.get('id'),
            item.get('src'),
            item.get('cur'),
        )
        for item in classified_data
    ]

    sql = """
        UPDATE transactions
        SET category = ?,
        sub_category = ?,
        confidence = ?
        WHERE id = ? AND source = ? AND currency = ?
    """

    # Use executemany to run the entire batch in one go
    with conn:
        conn.executemany(sql, update_payload)

    logger.info(f"Successfully updated {len(update_payload)} transactions.")
    return len(update_payload)


@flow(name="Categorise Transactions", on_failure=[notify_on_completion], on_crashed=[notify_on_completion], on_completion=[log_on_success])
async def categorise_transactions_flow():
    logger = get_run_logger()

    llm = OpenAIProvider()

    categorise_internal_transactions()
    transactions = get_uncategorised_transactions()

    # Merchants the owner has already decided are answered without asking the model; the rest of the batch sees the
    # owner's recent corrections as examples.
    known_txns = 0
    answered, transactions = split_known_merchants(transactions, feedback_table.known_merchants())
    if answered:
        known_txns = update_transaction_categories(answered)
        logger.info(f"{known_txns} transactions matched a merchant the owner already decided.")
    examples_block = format_examples_block(feedback_table.examples(MAX_EXAMPLES))

    token_transactions = list(map(prepare_for_llm, transactions))

    batches = get_batches(token_transactions, BATCH_SIZE)
    total_batches = math.ceil(len(token_transactions) / BATCH_SIZE)
    valid_txns = 0
    reject_txns = 0
    for i, batch in enumerate(batches):
        try:
            llm_response = await llm.classify_transactions(batch, examples_block)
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
                reject_txns += update_transaction_categories(rejected)
            valid_txns += update_transaction_categories(valid)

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
    result = {"categorised": valid_txns, "rejected": reject_txns, "from_known_merchants": known_txns,
              "named": named["applied"], "flagged": named["flagged"]}
    record_flow_result(result)
    return result
