"""
ml/categoriser/metrics.py
~~~~~~~~~~~~~~~~~~~~~~~~~
Scores for one method's predictions against the owner's answers.

A label is a (category, sub_category) pair. A prediction is None when the method has no answer for that row, or
(pair, probability) where probability may be None. Accuracy is over the rows the method answered; ``coverage`` says how
many that was, so a method cannot look good by answering only the easy rows without it showing.
"""

import math
from collections import Counter

# Upper bounds of the calibration bins. The first bin holds everything under 0.5.
BIN_EDGES = (0.5, 0.6, 0.7, 0.8, 0.9, 1.0)
THRESHOLDS = (0.5, 0.7, 0.9)


def _ratio(a: float, b: float) -> float | None:
    return round(a / b, 4) if b else None


def _accuracy(pairs: list[tuple]) -> dict:
    """``pairs`` is [(predicted pair, true pair)]."""
    return {
        "n": len(pairs),
        "accuracy_sub": _ratio(sum(p == t for p, t in pairs), len(pairs)),
        "accuracy_cat": _ratio(sum(p[0] == t[0] for p, t in pairs), len(pairs)),
    }


def interval(right: int, n: int) -> list[float] | None:
    """The 95% Wilson interval for an accuracy of ``right`` out of ``n``: how far chance alone could move it."""
    if not n:
        return None
    z = 1.96
    share = right / n
    middle = share + z * z / (2 * n)
    spread = z * math.sqrt(share * (1 - share) / n + z * z / (4 * n * n))
    return [round((middle - spread) / (1 + z * z / n), 4), round((middle + spread) / (1 + z * z / n), 4)]


def accuracy_on(predictions: list, truth: list[tuple], rows: list[int]) -> dict:
    """Sub-category accuracy over the answered rows among ``rows`` (positions in the test set)."""
    pairs = [(predictions[i][0], truth[i]) for i in rows if predictions[i] is not None]
    return {"n": len(pairs), "accuracy_sub": _ratio(sum(p == t for p, t in pairs), len(pairs))}


def per_category(pairs: list[tuple]) -> dict:
    """Precision, recall and F1 for each top-level category that was either true or predicted."""
    true = Counter(t[0] for _, t in pairs)
    predicted = Counter(p[0] for p, _ in pairs)
    hit = Counter(t[0] for p, t in pairs if p[0] == t[0])
    return {
        cat: {
            "support": true[cat],
            "predicted": predicted[cat],
            "precision": _ratio(hit[cat], predicted[cat]),
            "recall": _ratio(hit[cat], true[cat]),
            "f1": _ratio(2 * hit[cat], true[cat] + predicted[cat]),
        }
        for cat in sorted(set(true) | set(predicted))
    }


def confusion(pairs: list[tuple]) -> dict:
    """{true category: {predicted category: count}}."""
    out: dict[str, Counter] = {}
    for p, t in pairs:
        out.setdefault(t[0], Counter())[p[0]] += 1
    return {cat: dict(row) for cat, row in sorted(out.items())}


def calibration(scored: list[tuple]) -> dict | None:
    """How well stated probabilities match reality. ``scored`` is [(probability, was the sub-category right)].

    ``ece`` (expected calibration error) is the average gap between probability and accuracy, weighted by bin size.
    """
    if not scored:
        return None
    bins, gap, lower = [], 0.0, 0.0
    for upper in BIN_EDGES:
        inside = [(c, ok) for c, ok in scored if lower <= c < upper or (upper == 1.0 and c >= 1.0)]
        if inside:
            mean = sum(c for c, _ in inside) / len(inside)
            acc = sum(ok for _, ok in inside) / len(inside)
            gap += len(inside) * abs(mean - acc)
            bins.append({"from": lower, "to": upper, "n": len(inside),
                         "confidence": round(mean, 4), "accuracy": round(acc, 4)})
        lower = upper
    return {"ece": round(gap / len(scored), 4), "bins": bins}


def score(predictions: list, truth: list[tuple]) -> dict:
    answered = [(p, t) for p, t in zip(predictions, truth) if p is not None]
    pairs = [(p[0], t) for p, t in answered]
    scored = [(p[1], p[0] == t) for p, t in answered if p[1] is not None]
    return {
        **_accuracy(pairs),
        "interval_sub": interval(sum(p == t for p, t in pairs), len(pairs)),
        "coverage": _ratio(len(answered), len(truth)),
        "per_category": per_category(pairs),
        "confusion": confusion(pairs),
        "calibration": calibration(scored),
        "at_threshold": [
            {"threshold": th, "coverage": _ratio(len(kept), len(truth)), **_accuracy(kept)}
            for th in THRESHOLDS
            for kept in [[(p[0], t) for p, t in answered if p[1] is not None and p[1] >= th]]
        ] if scored else [],
    }
