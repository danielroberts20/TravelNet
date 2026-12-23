"""
ml/categoriser/models.py
~~~~~~~~~~~~~~~~~~~~~~~~
The two local methods being evaluated: merchant memory, and a small trained model.

Neither touches live categorisation. Both learn only from the rows they are given.
"""

import math
import re
import zlib

import numpy as np

from database.transaction.feedback import normalise_merchant

# Hashed features: large enough that collisions are rare for a few thousand transactions.
FEATURE_SIZE = 4096
EPOCHS = 600
LEARNING_RATE = 5.0
L2 = 2e-4


def label(row: dict) -> tuple[str, str]:
    return row["category"], row["sub_category"]


def _merchant_only(row: dict) -> str:
    return row.get("merchant") or ""


def _any_name(row: dict) -> str:
    return row.get("merchant") or row.get("payee") or row.get("description") or ""


def name_key(row: dict) -> str:
    """The name a transaction is remembered by: merchant, else payee, else description."""
    return normalise_merchant(_any_name(row))


def memory_predict(train: list[dict], test: list[dict], *, merchant_only: bool = False) -> list:
    """Answer a row when every earlier row with the same name and direction had the same label.

    ``merchant_only`` reproduces what the live flow does (``known_merchants``): banks that leave the merchant field
    empty are never matched. Otherwise the payee, then the description, stands in for it.
    """
    name = _merchant_only if merchant_only else _any_name

    def key(row):
        return normalise_merchant(name(row)), row["amount"] < 0

    seen: dict[tuple, set] = {}
    for row in train:
        if key(row)[0]:
            seen.setdefault(key(row), set()).add(label(row))
    out = []
    for row in test:
        labels = seen.get(key(row))
        out.append((next(iter(labels)), None) if labels and len(labels) == 1 else None)
    return out


def features(row: dict) -> list[str]:
    text = " ".join(str(row.get(k) or "") for k in ("merchant", "payee", "description")).lower()
    found = ["w:" + w for w in re.findall(r"[a-z]{2,}", text)]
    found += ["g:" + text[i:i + 4] for i in range(len(text) - 3)]
    found += [
        f"cur:{row.get('currency')}",
        f"src:{row.get('source')}",
        f"type:{row.get('transaction_type')}",
        f"detail:{row.get('transaction_detail')}",
        f"out:{row['amount'] < 0}",
        f"amount:{int(math.log2(abs(row['amount']) + 1))}",
        f"hour:{(row.get('timestamp') or '')[11:13]}",
    ]
    return found


def _matrix(rows: list[dict]) -> np.ndarray:
    matrix = np.zeros((len(rows), FEATURE_SIZE))
    for i, row in enumerate(rows):
        for f in features(row):
            matrix[i, zlib.crc32(f.encode()) % FEATURE_SIZE] += 1
    return matrix / np.maximum(np.linalg.norm(matrix, axis=1, keepdims=True), 1)


def _softmax(z: np.ndarray) -> np.ndarray:
    exp = np.exp(z - z.max(axis=1, keepdims=True))
    return exp / exp.sum(axis=1, keepdims=True)


def model_predict(train: list[dict], test: list[dict]) -> list:
    """Multinomial logistic regression on hashed text and transaction features. Deterministic; numpy only.

    The probabilities are the raw ones. Calibrating them is a later phase, and the report shows how far off they are.
    """
    if not train or not test:
        return [None] * len(test)
    labels = sorted({label(r) for r in train})
    index = {lab: i for i, lab in enumerate(labels)}
    x = _matrix(train)
    y = np.eye(len(labels))[[index[label(r)] for r in train]]
    weights = np.zeros((FEATURE_SIZE, len(labels)))
    bias = np.zeros(len(labels))
    for _ in range(EPOCHS):
        error = _softmax(x @ weights + bias) - y
        weights -= LEARNING_RATE * (x.T @ error / len(train) + L2 * weights)
        bias -= LEARNING_RATE * error.mean(axis=0)
    probabilities = _softmax(_matrix(test) @ weights + bias)
    return [(labels[int(p.argmax())], float(p.max())) for p in probabilities]
