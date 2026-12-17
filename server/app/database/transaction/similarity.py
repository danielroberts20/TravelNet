"""
database/transaction/similarity.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Soft ("fuzzy") matching of transactions, shared by friendly names, known places and the "previously categorised as"
hint on the review page. Pure functions only: no database access, so every rule here is easy to test.

Two transactions count as the same kind when BOTH hold:

  * their merchant names are close once card-terminal noise is stripped (``merchant_key``, ``name_score``), and
  * their amounts are close (``amount_relation``): within the larger of AMOUNT_TOLERANCE_PCT of the first amount or
    AMOUNT_TOLERANCE_ABS currency units, with the same sign.

An amount far from the usual one for that name is **unique**, not merely different: it is probably a different kind
of purchase (a 24 bar tab versus a 2,400 function booking), so it is never matched automatically and is raised for
review instead. "Far" means more than UNIQUE_RATIO times larger or smaller. Anything between "same" and "unique" is
**distant**: not the same rule, but not alarming either.
"""

import re
from difflib import SequenceMatcher

NAME_THRESHOLD = 0.85        # name_score at or above this counts as the same merchant
AMOUNT_TOLERANCE_PCT = 0.25  # "n plus or minus m": m is up to a quarter of n ...
AMOUNT_TOLERANCE_ABS = 5.0   # ... or this many currency units, whichever is larger
UNIQUE_RATIO = 3.0           # more than 3x bigger or smaller than the usual amount is unique

SAME = "same"
DISTANT = "distant"
UNIQUE = "unique"

# Card-terminal and wallet prefixes that say how it was paid, not who was paid.
_PREFIXES = re.compile(
    r"^(?:sq\s*\*|tst\s*\*|sp\s+|pp\s*\*|paypal\s*\*|google\s*\*|zlr\s*\*)\s*",
    re.IGNORECASE,
)
_PUNCT = re.compile(r"[^a-z0-9 ]+")


def merchant_key(text: str | None) -> str:
    """A merchant name reduced to what identifies the merchant.

    Lower-cased; card prefixes (``Sq *``, ``Tst*``), punctuation and reference-like tokens (anything with 4 or more
    digits, or just digits) dropped; whitespace collapsed. ``'SQ *VELUDO 12345 ST KILDA'`` becomes ``'veludo st kilda'``.
    """
    if not text:
        return ""
    s = _PREFIXES.sub("", text.strip().lower())
    s = _PUNCT.sub(" ", s)
    tokens = [t for t in s.split() if not t.isdigit() and sum(c.isdigit() for c in t) < 4]
    return " ".join(tokens)


def key_score(ka: str, kb: str) -> float:
    """How alike two already-reduced merchant keys are, 0 to 1."""
    if not ka or not kb:
        return 0.0
    if ka == kb:
        return 1.0
    ta, tb = set(ka.split()), set(kb.split())
    small, big = (ta, tb) if len(ta) <= len(tb) else (tb, ta)
    # "veludo" inside "veludo st kilda": one name extends the other. Only a distinctive word (4+ letters) counts.
    contained = bool(small) and small <= big and any(len(t) >= 4 for t in small)
    ratio = SequenceMatcher(None, ka, kb).ratio()
    return max(ratio, 0.9 if contained else 0.0)


def name_score(a: str | None, b: str | None) -> float:
    """How alike two merchant names are, 0 to 1. Keys are compared, not the raw text."""
    return key_score(merchant_key(a), merchant_key(b))


def same_merchant(a: str | None, b: str | None, threshold: float = NAME_THRESHOLD) -> bool:
    return name_score(a, b) >= threshold


def amount_relation(
    amount: float,
    centre: float,
    *,
    pct: float = AMOUNT_TOLERANCE_PCT,
    absolute: float = AMOUNT_TOLERANCE_ABS,
    unique_ratio: float = UNIQUE_RATIO,
) -> str:
    """SAME, DISTANT or UNIQUE for ``amount`` against the usual amount ``centre`` (same currency assumed).

    Opposite signs (money in versus money out) are DISTANT: a refund is not the same kind of event as the purchase.
    """
    if (amount < 0) != (centre < 0):
        return DISTANT
    a, c = abs(amount), abs(centre)
    if abs(a - c) <= max(absolute, pct * c):
        return SAME
    lo, hi = min(a, c), max(a, c)
    if lo == 0 or hi / lo > unique_ratio:
        return UNIQUE
    return DISTANT


def merchant_text(row) -> str:
    """The best name to match on for a transaction row (dict or sqlite Row): merchant, else payee, else description."""
    for field in ("merchant", "payee", "description"):
        try:
            value = row[field]
        except (KeyError, IndexError):
            value = None
        if value and str(value).strip():
            return str(value)
    return ""
