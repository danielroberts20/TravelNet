"""
automation/scan.py
~~~~~~~~~~~~~~~~~~
Find things in shortcut, script and flow text that must not be public, and redact secrets everywhere.

Two classes of hit:

* **secret** (tokens, keys, passwords, long hex or base64, webhook URLs with their key, coordinates): redacted in every
  output, internal pages included. The docs repository never holds a secret value, even though it is private.
* **private** (IP addresses, the tailnet, hostnames under the project domain, host:port, host paths, e-mail
  addresses, the docs repo's private terms): left visible on internal pages, never on public ones.

Any hit makes the item internal-only and adds a review reason (docs plans/SHORTCUT_DOCS.md, section 5). The patterns
follow the docs repository's `tools/guard_public.py`, which also scans the public edition before every push, so this is
the first of two nets, not the only one. Hits are reported by kind and count only: a value is never logged or returned.
"""
from __future__ import annotations

import math
import re
from collections import Counter
from pathlib import Path

_UUID = re.compile(r"\b[0-9A-Fa-f]{8}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{12}\b")

SECRET_PATTERNS = {
    "bearer token": r"(?i)\bbearer\s+[A-Za-z0-9._~+/=-]{12,}",
    "secret assignment": r"(?i)\b(?:password|passwd|token|secret|api[_-]?key)\s*[=:]\s*[\"']?[A-Za-z0-9+/_\-]{12,}",
    "long hex": r"\b[A-Fa-f0-9]{40,}\b",
    "long base64": r"(?<![A-Za-z0-9+/])[A-Za-z0-9+/]{48,}={0,2}",
    "webhook": r"https?://[^\s\"'<>]*(?:pushcut|hc-ping|healthchecks\.io/ping|hooks\.slack|discord(?:app)?\.com/api/webhooks)"
               r"[^\s\"'<>]*",
    "private key": r"-----BEGIN [A-Z ]*PRIVATE KEY-----",
    "coordinates": r"-?\b\d{1,3}\.\d{4,}\s*,\s*-?\d{1,3}\.\d{4,}\b",
}
PRIVATE_PATTERNS = {
    "ipv4": r"\b(?:(?:25[0-5]|2[0-4]\d|1?\d?\d)\.){3}(?:25[0-5]|2[0-4]\d|1?\d?\d)\b",
    "tailnet": r"\b[\w-]+\.ts\.net\b|\btail[0-9a-f]{6}\b",
    "hostname": r"\b(?:[a-z0-9-]+\.)+travelnet\.dev\b",
    "host:port": r"\b[a-z][\w.-]*(?<!\.py)(?<!\.md)(?<!\.js):\d{2,5}\b(?!:)",
    "host path": r"(?<![\w.])/(?:home|mnt|etc|var|root|srv|opt)/[\w./-]*",
    "email": r"\b[\w.+-]+@[\w-]+\.[a-z][\w.]*\b",
}
_SECRET = {k: re.compile(v) for k, v in SECRET_PATTERNS.items()}
_PRIVATE = {k: re.compile(v) for k, v in PRIVATE_PATTERNS.items()}
_TOKENISH = re.compile(r"[A-Za-z0-9_\-]{24,}")


def _entropy(s: str) -> float:
    counts = Counter(s)
    return -sum(c / len(s) * math.log2(c / len(s)) for c in counts.values())


def _high_entropy_spans(text: str):
    """Random-looking runs (API keys without a telling prefix). UUIDs and plain words are not counted."""
    for m in _TOKENISH.finditer(_UUID.sub(lambda u: " " * len(u.group(0)), text)):
        s = m.group(0)
        if s.islower() and s.replace("_", "").replace("-", "").isalpha():
            continue
        # Keys mix letters and digits; Apple's own CamelCase type names (WFCoercionVariableAggrandizement) do not.
        if not (any(c.isdigit() for c in s) and any(c.isalpha() for c in s)):
            continue
        if _entropy(s) >= 4.0:
            yield m.start(), m.end()


def load_private_terms(path: Path | str | None) -> list[str]:
    """The docs repo's tools/private_terms.txt (one term per line, # comments); missing file means none."""
    if not path:
        return []
    p = Path(path)
    if not p.exists():
        return []
    return [l.strip() for l in p.read_text(encoding="utf-8").splitlines() if l.strip() and not l.startswith("#")]


# Parameter keys whose values are structure written by the Shortcuts app, never text the owner typed: not scanned,
# not rendered. fileLocation holds iCloud bookmark ids (crossDeviceItemID), which look like keys but are not secrets.
STRUCTURAL_KEYS = frozenset({
    "Type", "WFSerializationType", "UUID", "OutputUUID", "GroupingIdentifier", "CoercionItemClass",
    "WFWorkflowActionIdentifier", "AppIntentDescriptor", "fileLocation", "TeamIdentifier", "BundleIdentifier",
    "WFFileLocationType", "fileProviderDomainID", "crossDeviceItemID", "relativeSubpath",
})


def walk_strings(value, key: str | None = None):
    """Every string the owner could have typed, skipping structural keys."""
    if key in STRUCTURAL_KEYS:
        return
    if isinstance(value, dict):
        for k, v in value.items():
            yield from walk_strings(v, k)
    elif isinstance(value, list):
        for v in value:
            yield from walk_strings(v, key)
    elif isinstance(value, str):
        yield value


class Scanner:
    def __init__(self, private_terms: list[str] | None = None):
        terms = [t for t in (private_terms or []) if len(t) >= 3]
        self._terms = re.compile("|".join(re.escape(t) for t in terms), re.I) if terms else None

    def _spans(self, text: str):
        """Yield (start, end, kind, is_secret) for every hit, in text order."""
        hits = []
        for kind, rx in _SECRET.items():
            hits += [(m.start(), m.end(), kind, True) for m in rx.finditer(text)]
        hits += [(a, b, "high-entropy string", True) for a, b in _high_entropy_spans(text)]
        for kind, rx in _PRIVATE.items():
            hits += [(m.start(), m.end(), kind, False) for m in rx.finditer(text)]
        if self._terms:
            hits += [(m.start(), m.end(), "private term", False) for m in self._terms.finditer(text)]
        return sorted(hits)

    def kinds(self, text: str) -> Counter:
        """Hit kinds and counts in `text` (never the values)."""
        return Counter(kind for _, _, kind, _ in self._spans(text or ""))

    def kinds_in(self, value) -> Counter:
        """Hit kinds and counts across every owner-typed string in a nested value."""
        total = Counter()
        for s in walk_strings(value):
            total += self.kinds(s.replace("\ufffc", " "))
        return total

    def redact(self, text: str, *, private_too: bool = False) -> str:
        """Replace secret hits (and, if asked, private hits) with a marker naming the kind and length."""
        if not text:
            return text
        out, pos = [], 0
        for start, end, kind, secret in self._spans(text):
            if not (secret or private_too) or start < pos:
                continue
            out.append(text[pos:start])
            out.append(f"«redacted: {kind}, {end - start} characters»")
            pos = end
        out.append(text[pos:])
        return "".join(out)
