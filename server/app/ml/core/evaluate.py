"""
ml/core/evaluate.py
~~~~~~~~~~~~~~~~~~~
Walk-forward splits, the promotion rule and the fallback rule. Pure, so a model's train() can use it on the PC.
"""
from __future__ import annotations

import math

FALLBACK_DAYS = 14


def walk_forward_splits(dates, min_train_days: int, test_days: int = 7):
    """Yield (train_dates, test_dates) in time order. Every train date is earlier than every test date."""
    days = sorted(set(dates))
    for start in range(min_train_days, len(days), test_days):
        yield days[:start], days[start:start + test_days]


def cut(frames: dict, dates) -> dict:
    """The frames limited to these dates. `static_*` frames are passed whole; any other frame needs `date`."""
    wanted = set(dates)
    return {name: f if name.startswith("static_") else f[f["date"].isin(wanted)] for name, f in frames.items()}


def _usable(value) -> bool:
    return value is not None and not (isinstance(value, float) and math.isnan(value))


def better(a, b, higher_is_better: bool) -> bool:
    """True when a is strictly better than b. A missing score is never better."""
    if not (_usable(a) and _usable(b)):
        return False
    return a > b if higher_is_better else a < b


def should_promote(metric: str, higher_is_better: bool, scores: dict, simple_scores: dict) -> tuple[bool, str]:
    """A newly trained model serves only if it beats the simple method on the same walk-forward days.

    It is not compared with the serving run's stored score: that covers an earlier, shorter period, so a run of harder
    days would block every later refit. Nor can the serving file be scored again on these days: it was trained on most
    of them."""
    if not better(scores.get(metric), simple_scores.get(metric), higher_is_better):
        return False, "The new version did not beat the simple method."
    return True, "The new version beat the simple method."


def fallback(pairs, score, metric: str, higher_is_better: bool, days: int = FALLBACK_DAYS):
    """(use_simple, model_score, simple_score) from (date, model_value, simple_value, actual) pairs.

    Scores cover the latest `days` dates that have pairs. The simple method takes over only when there are that many
    dates and the model's score over them is worse.
    """
    latest = set(sorted({p[0] for p in pairs})[-days:])
    window = [p for p in pairs if p[0] in latest]
    if not window:
        return False, None, None
    actual = [p[3] for p in window]
    model_score = score([p[1] for p in window], actual).get(metric)
    simple_score = score([p[2] for p in window], actual).get(metric)
    use_simple = len(latest) >= days and better(simple_score, model_score, higher_is_better)
    return use_simple, model_score, simple_score
