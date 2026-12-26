"""
ml/nn/hmm.py
~~~~~~~~~~~~
The most likely state sequence of a hidden Markov model (Viterbi). Pure Python, so it is shipped and tested easily.
"""
from __future__ import annotations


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
