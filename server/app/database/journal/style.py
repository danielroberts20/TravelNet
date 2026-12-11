"""
database/journal/style.py
~~~~~~~~~~~~~~~~~~~~~~~~~
Learn how the user edits AI drafts, without ever keeping or sending the texts.

When a draft-assisted entry is saved, the original draft and the saved text are compared
word by word (case and punctuation ignored). Only two things are stored:

  ops    short phrase corrections: {"op": "delete"|"replace", "before": ..., "after": ...}
         (each side at most MAX_PHRASE words; longer rewrites and pure insertions, which are
         the user's own content, are ignored)
  stats  a few counts: how much the user shortened the draft, how many numbers they removed,
         whether they lowercased the sentence openings

`style_rules` turns those into short instructions for the drafting model. A phrase correction
only becomes a rule once it has recurred in MIN_REPEAT different drafts, so one-off personal
content (a name, a place) never leaves this database; only repeated stylistic habits do.
"""

import difflib
import json
import re
import statistics
from collections import Counter
from typing import Optional

MAX_PHRASE = 6
MIN_REPEAT = 2
MIN_DRAFTS_FOR_STATS = 3
RECENT_DRAFTS = 30
MAX_RULES = 8


def _tokens(text: str) -> list[str]:
    return text.split()


def _norm(tok: str) -> str:
    return re.sub(r"^\W+|\W+$", "", tok).casefold()


def _openings(text: str) -> list[str]:
    return [s.strip()[0] for s in re.split(r"(?<=[.!?])\s+|\n+", text) if s.strip() and s.strip()[0].isalpha()]


def diff_edits(draft: str, final: str) -> tuple[list[dict], dict]:
    """Compare a draft with the text the user saved. Returns (ops, stats); keeps no text beyond short phrases."""
    d, f = _tokens(draft), _tokens(final)
    dn, fn = [_norm(t) for t in d], [_norm(t) for t in f]
    ops = []
    for tag, i1, i2, j1, j2 in difflib.SequenceMatcher(a=dn, b=fn, autojunk=False).get_opcodes():
        before, after = " ".join(dn[i1:i2]).strip(), " ".join(fn[j1:j2]).strip()
        if tag not in ("replace", "delete") or not before:
            continue
        if (i2 - i1) > MAX_PHRASE or (j2 - j1) > MAX_PHRASE:
            continue
        if any(ch.isdigit() for ch in before):
            continue                      # numbers are handled by the "numbers_removed" habit, not as phrases
        ops.append({"op": "delete" if tag == "delete" else "replace", "before": before, "after": after})

    d_open, f_open = _openings(draft), _openings(final)
    def lower_rate(chars): return (sum(c.islower() for c in chars) / len(chars)) if chars else None
    final_numbers = {n for n in fn if any(ch.isdigit() for ch in n)}
    stats = {
        "length_ratio": round(len(f) / len(d), 2) if d else None,
        "numbers_removed": sum(1 for n in dn if any(ch.isdigit() for ch in n) and n not in final_numbers),
        "draft_lower_rate": lower_rate(d_open), "final_lower_rate": lower_rate(f_open),
    }
    return ops, stats


def record_edits(conn, entry_id: str, draft: str, final: str) -> None:
    ops, stats = diff_edits(draft, final)
    conn.execute("INSERT INTO journal_draft_edits (entry_id, ops_json, stats_json) VALUES (?,?,?)",
                 (entry_id, json.dumps(ops), json.dumps(stats)))


def style_rules(conn, min_repeat: int = MIN_REPEAT) -> tuple[list[str], int]:
    """(rules, drafts_analysed): instructions learned from the user's recurring edits."""
    rows = conn.execute("SELECT ops_json, stats_json FROM journal_draft_edits ORDER BY id DESC LIMIT ?",
                        (RECENT_DRAFTS,)).fetchall()
    n = len(rows)
    if not n:
        return [], 0
    rules: list[str] = []

    # Phrase corrections that recur across different drafts.
    seen: dict[tuple, int] = Counter()
    for r in rows:
        for key in {(o["op"], o["before"], o["after"]) for o in json.loads(r["ops_json"])}:
            seen[key] += 1
    deleted = {b for (op, b, a), c in seen.items() if op == "delete" and c >= min_repeat}
    for (op, b, a), c in sorted(seen.items(), key=lambda kv: -kv[1]):
        if c < min_repeat:
            break
        if op == "delete":
            rules.append(f'Leave out the phrase "{b}": Dan deletes it when it appears.')
        elif b not in deleted:
            rules.append(f'Write "{a}" instead of "{b}": Dan makes that change.')

    # Habits across drafts (needs a few drafts so one odd day does not decide).
    if n >= MIN_DRAFTS_FOR_STATS:
        stats = [json.loads(r["stats_json"]) for r in rows]
        lower = [s for s in stats if s.get("final_lower_rate") is not None and s.get("draft_lower_rate") is not None]
        if lower and sum(1 for s in lower if s["final_lower_rate"] > 0.7 and s["draft_lower_rate"] < 0.5) / len(lower) >= 0.6:
            rules.append("Write in lowercase, including sentence openings: Dan lowercases drafts he edits. "
                         "Keep any capitals he typed himself (nicknames, initials, acronyms like OH or LITs, names).")
        if sum(1 for s in stats if s["numbers_removed"] > 0) / n >= 0.6:
            rules.append("Avoid numbers (steps, times, amounts) unless essential: Dan removes them when editing.")
        ratios = [s["length_ratio"] for s in stats if s.get("length_ratio")]
        if len(ratios) >= MIN_DRAFTS_FOR_STATS:
            med = statistics.median(ratios)
            if med < 0.8:
                rules.append(f"Be briefer: Dan usually cuts drafts to about {round(med * 100)}% of their length.")
            elif med > 1.3:
                rules.append("Say a little more: Dan usually adds to drafts, so they come out too thin.")
    return rules[:MAX_RULES], n
