"""
ml/photos/describe.py
~~~~~~~~~~~~~~~~~~~~~
Pure logic for photo descriptions (no I/O): the prompt and its location line, the checks on the model's reply, the
tidying of its values, and the burst rule. Chosen after the 2026-12-05 dry run (docs: plans/PHOTO_DESCRIPTIONS.md):
Gemma 3 12B, prompt "v8b" = the owner's preferred "v3 combined" wording (prompt_v8b.txt, unchanged) plus a location
line, with the fixes done here rather than in the prompt.
"""

from __future__ import annotations

import json
import re
from datetime import datetime
from pathlib import Path
from typing import Optional

PROMPT_VERSION = "v8b"
PROMPT = (Path(__file__).with_name("prompt_v8b.txt")).read_text().strip()

GROUPS = ("none", "solo", "pair", "small group", "large group", "crowd")
OCCASIONS = ("party", "night out", "meal out", "concert", "festival", "wedding", "sports match", "conference")
MAX_KEYWORDS = 10

# Words that describe what a person looks like or wears, or how people are related. The prompt forbids them; a reply
# that still uses one is rewritten once, and a row still flagged after that is kept out of Trevor's view.
BANNED = re.compile(
    r"\b(wearing|wears|wore|dressed|glasses|sunglasses|shirt|t-shirt|dress|hat|jacket|beard|hair|blonde|"
    r"man|men|woman|women|girl|girls|boy|boys|guy|guys|lady|ladies|gentleman|"
    r"friend|friends|family|couple|boyfriend|girlfriend|husband|wife|students?|young|elderly|teenagers?|kids?)\b",
    re.I)
# A summary that talks about the photo instead of what it shows ("This photo shows ...", "... is captured in this photo").
OPENER = re.compile(
    r"^((this|the) (\w+ )?(photo|image|picture|shot|view|scene) (shows|captures|depicts|features|is of)\b|"
    r"(this|here) is (a|an|the) )|(captured|shown|seen) in (this|the) (photo|image|picture)",
    re.I)


def context_line(ctx: dict) -> str:
    """The location line appended to the prompt: coordinates, the geocoded place, the owner's label. '' if none."""
    bits = []
    if ctx.get("lat") is not None and ctx.get("lon") is not None:
        bits.append(f"coordinates {round(float(ctx['lat']), 4)}, {round(float(ctx['lon']), 4)}")
    if ctx.get("place"):
        bits.append(f"in {ctx['place']}")
    if ctx.get("label"):
        bits.append(f'at a place the owner calls "{ctx["label"]}"')
    if not bits:
        return ""
    return ("\nWhere it was taken (from the phone, not from the photo): " + "; ".join(bits) + ". Use this only to name "
            "the place or things you can actually see, such as the city, the coast or a landmark. Never add anything "
            "to the description because of it, and never use a place name to say how people are related.")


def build_prompt(ctx: dict) -> str:
    return PROMPT + context_line(ctx)


def place_name(row: dict) -> Optional[str]:
    """'suburb, city, region, country' from a places row, without repeats or blanks."""
    parts = [row.get("suburb"), row.get("city") or row.get("locality"), row.get("region"), row.get("country")]
    names = list(dict.fromkeys(p for p in parts if p))
    return ", ".join(names) or None


def parse_reply(text: str) -> Optional[dict]:
    try:
        d = json.loads(text)
    except (TypeError, ValueError):
        return None
    return d if isinstance(d, dict) and str(d.get("summary") or "").strip() else None


def problems(d: dict) -> dict:
    """What the rewrite has to fix: banned words (summary and keywords) and a 'This photo shows' opener."""
    text = str(d.get("summary") or "") + " " + " ".join(str(k) for k in (d.get("keywords") or []))
    words = sorted({m.group(0).lower() for m in BANNED.finditer(text)})
    return {"words": words, "opener": bool(OPENER.search(str(d.get("summary") or "")))}


def rewrite_request(reply: str, found: dict) -> str:
    asks = []
    if found["words"]:
        asks.append("does not use these words: " + ", ".join(found["words"]) +
                    ", and says nothing about how people look, what they wear or how they are related")
    if found["opener"]:
        asks.append("rewrites only the first sentence of the summary so it starts with what is shown and does not "
                    "mention the photo, image or picture at all, as a full natural sentence")
    return ("Rewrite this photo description so it " + "; and ".join(asks) +
            ". Keep everything else the same. Reply with JSON only.\n" + reply)


def tidy(d: dict) -> dict:
    """Fixed values for group and occasion, lowercase keywords (at most 10), plain strings."""
    g = str(d.get("group") or "").strip().lower()
    group = next((v for v in GROUPS if g.startswith(v)), "none")
    o = str(d.get("occasion") or "").strip().lower()
    occasion = next((v for v in OCCASIONS if v in o), None)
    kws = d.get("keywords") or []
    if isinstance(kws, str):
        kws = [k for k in re.split(r"[,;]", kws)]
    keywords = list(dict.fromkeys(str(k).strip().lower() for k in kws if str(k).strip()))[:MAX_KEYWORDS]
    return {"summary": " ".join(str(d.get("summary") or "").split()),
            "place_type": (str(d.get("place_type") or "").strip() or None),
            "group": group, "occasion": occasion, "keywords": keywords}


def skip_bursts(photos: list[dict], burst_seconds: float, described: Optional[list[dict]] = None) -> tuple[list[dict], list[dict]]:
    """Split candidates (sorted by taken_at) into (to describe, burst skips).

    A photo taken within `burst_seconds` of one already kept (or already described) at the same place_id is a burst
    shot. Photos without a time or place are never skipped.
    """
    keep, skipped = [], []
    last: dict = {}
    for p in sorted(described or [], key=lambda r: r["taken_at"] or ""):
        if p.get("place_id") is not None and p.get("taken_at"):
            last[p["place_id"]] = _ts(p["taken_at"])
    for p in sorted(photos, key=lambda r: r["taken_at"] or ""):
        ts, place = _ts(p.get("taken_at")), p.get("place_id")
        prev = last.get(place) if place is not None else None
        if ts and prev and abs((ts - prev).total_seconds()) <= burst_seconds:
            skipped.append(p)
            continue
        keep.append(p)
        if ts and place is not None:
            last[place] = ts
    return keep, skipped


def _ts(s) -> Optional[datetime]:
    if not s:
        return None
    try:
        return datetime.fromisoformat(str(s).replace("Z", "+00:00"))
    except ValueError:
        return None


def gpu_share(ps_output: str, model: str) -> Optional[float]:
    """GPU fraction (0..1) for `model` from `ollama ps`, e.g. '16%/84% CPU/GPU' -> 0.84, '100% GPU' -> 1.0."""
    for line in ps_output.splitlines():
        if not line.startswith(model):
            continue
        m = re.search(r"(\d+)%/(\d+)%\s+CPU/GPU", line)
        if m:
            return int(m.group(2)) / 100
        m = re.search(r"(\d+)%\s+(GPU|CPU)\b", line)
        if m:
            return int(m.group(1)) / 100 if m.group(2) == "GPU" else 1 - int(m.group(1)) / 100
    return None


__all__ = ["PROMPT_VERSION", "PROMPT", "GROUPS", "OCCASIONS", "context_line", "build_prompt", "place_name",
           "parse_reply", "problems", "rewrite_request", "tidy", "skip_bursts", "gpu_share"]
