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
CALIBRATION_FRACTION = 0.2
MIN_CALIBRATION_ROWS = 20
TEMPERATURES = np.exp(np.linspace(np.log(0.1), np.log(4.0), 75))


def label(row: dict) -> tuple[str, str]:
    return row["category"], row["sub_category"]


def _merchant_only(row: dict) -> str:
    return row.get("merchant") or ""


def _any_name(row: dict) -> str:
    return row.get("merchant") or row.get("payee") or row.get("description") or ""


def name_key(row: dict) -> str:
    """The name a transaction is remembered by: merchant, else payee, else description, with runs of digits masked.

    Masking the digits is what lets card, reference and date numbers vary between two payments of the same kind, such
    as a top-up or a move between the owner's own accounts.
    """
    return re.sub(r"\d+", "#", normalise_merchant(_any_name(row)))


def memory_predict(train: list[dict], test: list[dict], *, merchant_only: bool = False) -> list:
    """Answer a row when every earlier row with the same name and direction had the same label.

    ``merchant_only`` reproduces what the live flow does (``known_merchants``): banks that leave the merchant field
    empty are never matched. Otherwise the payee, then the description, stands in for it.
    """
    def key(row):
        name = normalise_merchant(_merchant_only(row)) if merchant_only else name_key(row)
        return name, row["amount"] < 0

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


def nearest(train: list[dict], rows: list[dict], *, per_row: int, limit: int) -> list[dict]:
    """The reviewed transactions most like any of ``rows``, at most ``limit``, closest first.

    Every row gets its nearest one before any row gets a second. Two examples with the same name, direction and
    answer say the same thing, so only one is kept.
    """
    if not train or not rows:
        return []
    similarity = _matrix(rows) @ _matrix(train).T
    order = np.argsort(-similarity, axis=1, kind="stable")[:, :per_row]
    picked, seen = [], set()
    for rank in range(order.shape[1]):
        for i in order[:, rank]:
            example = train[int(i)]
            key = (name_key(example), example["amount"] < 0, label(example))
            if key not in seen and len(picked) < limit:
                seen.add(key)
                picked.append(example)
    return picked


def _softmax(z: np.ndarray) -> np.ndarray:
    exp = np.exp(z - z.max(axis=1, keepdims=True))
    return exp / exp.sum(axis=1, keepdims=True)


def _train(x: np.ndarray, y: np.ndarray, by_row: bool | None = None) -> tuple[np.ndarray, np.ndarray]:
    """Weights and bias of a multinomial logistic regression, by full-batch gradient descent from zero.

    With fewer rows than features the same steps are taken on one coefficient per row (weights = x' * coefficients),
    which gives the same answer and is several times quicker on the Pi.
    """
    n, size = x.shape
    bias = np.zeros(y.shape[1])
    by_row = n < size if by_row is None else by_row
    kernel = x @ x.T if by_row else None
    coef = np.zeros((n if by_row else size, y.shape[1]))
    for _ in range(EPOCHS):
        error = _softmax((kernel if by_row else x) @ coef + bias) - y
        coef -= LEARNING_RATE * ((error if by_row else x.T @ error) / n + L2 * coef)
        bias -= LEARNING_RATE * error.mean(axis=0)
    return (x.T @ coef if by_row else coef), bias


def _logits(train: list[dict], test: list[dict]) -> tuple[np.ndarray, list]:
    labels = sorted({label(r) for r in train})
    index = {lab: i for i, lab in enumerate(labels)}
    y = np.eye(len(labels))[[index[label(r)] for r in train]]
    weights, bias = _train(_matrix(train), y)
    return _matrix(test) @ weights + bias, labels


def temperature(train: list[dict]) -> float:
    """The number to divide the model's scores by so its probabilities match how often it is right.

    Fitted the way the model is used: learn from the older rows, then pick the value that best fits the newest fifth.
    ``train`` must be in time order. 1.0 (no change) when there is too little to fit on.
    """
    cut = int(len(train) * (1 - CALIBRATION_FRACTION))
    older, newer = train[:cut], train[cut:]
    if not older:
        return 1.0
    scores, labels = _logits(older, newer)
    index = {lab: i for i, lab in enumerate(labels)}
    seen = [(i, index[label(r)]) for i, r in enumerate(newer) if label(r) in index]
    if len(seen) < MIN_CALIBRATION_ROWS:
        return 1.0
    rows, columns = [list(part) for part in zip(*seen)]

    def loss(value: float) -> float:
        return float(-np.log(_softmax(scores[rows] / value)[np.arange(len(rows)), columns] + 1e-12).mean())

    return float(min(TEMPERATURES, key=loss))


def model_predict(train: list[dict], test: list[dict], *, calibrate: bool = True) -> list:
    """Multinomial logistic regression on hashed text and transaction features. Deterministic; numpy only.

    ``train`` must be in time order. The probabilities are calibrated unless ``calibrate`` is off.
    """
    if not train or not test:
        return [None] * len(test)
    scores, labels = _logits(train, test)
    probabilities = _softmax(scores / (temperature(train) if calibrate else 1.0))
    return [(labels[int(p.argmax())], float(p.max())) for p in probabilities]
