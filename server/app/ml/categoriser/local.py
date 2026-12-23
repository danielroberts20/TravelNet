"""
ml/categoriser/local.py
~~~~~~~~~~~~~~~~~~~~~~~
The steps of categorisation that run on the Pi, before anything is sent to OpenAI: merchant memory, then the small
model when it is sure enough. The categorise flow and the evaluation both call ``answers``, so the report measures
what runs.
"""

import sqlite3

from database.transaction.states import NOT_SPENT
from ml.categoriser.models import label, memory_predict, model_predict

MEMORY = "memory"
MODEL = "model"
# The model answers only at or above this calibrated probability. Below it, its answers are not reliable enough.
MIN_CONFIDENCE = 0.8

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


def answers(train: list[dict], rows: list[dict]) -> list:
    """For each row, (step, (category, sub_category), confidence), or None to pass it on to OpenAI.

    ``train`` is reviewed rows in time order. A memory answer carries confidence 1.0.
    """
    if not train or not rows:
        return [None] * len(rows)
    out = []
    for remembered, guessed in zip(memory_predict(train, rows), model_predict(train, rows)):
        if remembered:
            out.append((MEMORY, remembered[0], 1.0))
        elif guessed and guessed[1] >= MIN_CONFIDENCE:
            out.append((MODEL, guessed[0], guessed[1]))
        else:
            out.append(None)
    return out
