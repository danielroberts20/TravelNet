"""
ml/nn/hmm.py
~~~~~~~~~~~~
The most likely state sequence of a hidden Markov model (Viterbi). Also Gaussian outputs with missing values, and their training. Needs only numpy, so it ships to the PC.
"""
from __future__ import annotations

import numpy as np


def viterbi(scores, switch_cost) -> list[int]:
    """The best state for every step.

    scores       steps x states, the log-likelihood of each step under each state (any constant may be added per step)
    switch_cost  what changing state costs on arriving at each step, one number per step (the first is not used)
    """
    rows = [[float(v) for v in row] for row in scores]
    if not rows:
        return []
    best, back = rows[0], []
    for row, cost in zip(rows[1:], list(switch_cost)[1:]):
        top = max(range(len(best)), key=best.__getitem__)
        jump = best[top] - cost
        came = [s if best[s] >= jump else top for s in range(len(best))]
        best = [max(best[s], jump) + row[s] for s in range(len(best))]
        back.append(came)
    state = max(range(len(best)), key=best.__getitem__)
    path = [state]
    for came in reversed(back):
        state = came[state]
        path.append(state)
    return path[::-1]


# ── Gaussian outputs with missing values (L12) ───────────────────────────────
# A day is a vector of measures and any of them may be NaN: it then says nothing about the state. Variances are diagonal.


def emission_log(x: np.ndarray, means: np.ndarray, var: np.ndarray) -> np.ndarray:
    """steps x states: the log-likelihood of each step's seen values under each state."""
    seen = ~np.isnan(x)
    off = np.where(seen, x, 0.0)[:, None, :] - means[None, :, :]
    part = -0.5 * (off ** 2 / var + np.log(2 * np.pi * var))
    return (part * seen[:, None, :]).sum(axis=2)


def forward(logb: np.ndarray, start: np.ndarray, trans: np.ndarray) -> tuple[np.ndarray, float]:
    """(steps x states probabilities given the steps so far, log-likelihood). Row t never looks past step t."""
    alpha, total = np.zeros_like(logb), 0.0
    for t in range(len(logb)):
        top = logb[t].max()
        row = (start if t == 0 else alpha[t - 1] @ trans) * np.exp(logb[t] - top)
        mass = row.sum()
        alpha[t], total = row / mass, total + np.log(mass) + top
    return alpha, float(total)


def smooth(logb: np.ndarray, start: np.ndarray, trans: np.ndarray) -> tuple[np.ndarray, np.ndarray, float]:
    """(steps x states probabilities given every step, expected number of each change, log-likelihood)."""
    alpha, total = forward(logb, start, trans)
    like = np.exp(logb - logb.max(axis=1, keepdims=True))
    beta, changes = np.ones_like(alpha), np.zeros_like(trans)
    for t in range(len(logb) - 2, -1, -1):
        ahead = like[t + 1] * beta[t + 1]
        pair = alpha[t][:, None] * trans * ahead[None, :]
        changes += pair / pair.sum()
        row = trans @ ahead
        beta[t] = row / row.sum()
    gamma = alpha * beta
    return gamma / gamma.sum(axis=1, keepdims=True), changes, total


def fit_gaussian(x: np.ndarray, k: int, stay: float, seed: int, iters: int = 60, var_floor: float = 0.1) -> dict:
    """Baum-Welch from one random start. ``stay`` is the pseudo-count of staying in a state: the stay-put prior."""
    rng = np.random.default_rng(seed)
    filled = np.where(np.isnan(x), 0.0, x)
    means = filled[rng.choice(len(x), size=k, replace=len(x) < k)].astype(float)
    for _ in range(10):                                       # a few k-means steps to start from
        near = ((filled[:, None, :] - means[None]) ** 2).sum(axis=2).argmin(axis=1)
        means = np.array([filled[near == s].mean(axis=0) if (near == s).any() else means[s] for s in range(k)])
    var = np.ones_like(means)
    start = np.full(k, 1.0 / k)
    prior = np.full((k, k), 0.2) + np.eye(k) * stay
    trans = prior / prior.sum(axis=1, keepdims=True)
    seen = (~np.isnan(x)).astype(float)
    last = -np.inf
    for _ in range(iters):
        gamma, changes, total = smooth(emission_log(x, means, var), start, trans)
        if total - last < 1e-4:
            break
        last = total
        start = (gamma[0] + 0.1) / (gamma[0] + 0.1).sum()
        trans = changes + prior
        trans /= trans.sum(axis=1, keepdims=True)
        weight = gamma.T @ seen
        has = weight > 1e-6
        means = np.where(has, (gamma.T @ filled) / np.maximum(weight, 1e-6), 0.0)
        spread = np.stack([(gamma[:, s:s + 1] * seen * (filled - means[s]) ** 2).sum(axis=0) for s in range(k)])
        var = np.where(has, np.maximum(spread / np.maximum(weight, 1e-6), var_floor), 1.0)
    total = forward(emission_log(x, means, var), start, trans)[1]
    return {"start": start, "trans": trans, "means": means, "var": var, "loglik": total}
