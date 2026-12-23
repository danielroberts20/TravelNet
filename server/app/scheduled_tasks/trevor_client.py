"""
Shared bits for the flows that send FACTS to Trevor's /insights endpoints (daily brief, anomaly explainer, failure triage).
Trevor narrates and stores; TravelNet never lets the model touch its data. Each flow checks its own toggle first so a
disabled feature spends nothing, and Trevor checks again (master switch, monthly cap).
"""
import re

import httpx

from config.editable import load_overrides
from config.settings import settings
from metadata.trevor_insights import insights_state

_SECRETS = re.compile(r"(?i)\b(token|key|secret|password|passwd|authorization|bearer)\b\s*[=:]?\s*(?:bearer\s+)?\S+")
_LONG = re.compile(r"\b[A-Za-z0-9_\-]{32,}\b")


def feature_on(name: str) -> bool:
    load_overrides()  # flow processes do not load saved settings by themselves; without this the switch reads as its default, off
    return bool(insights_state()["features"].get(name))


def scrub(text: str, limit: int = 600) -> str:
    """Error text goes to the model vendor: drop anything that looks like a credential, and cap the length."""
    return _LONG.sub("[redacted]", _SECRETS.sub(lambda m: m.group(1) + " [redacted]", text or ""))[:limit]


def post_explain(feature: str, subject: str, facts: dict, post=httpx.post) -> dict:
    r = post(f"{settings.trevor_url}/insights/explain", json={"feature": feature, "subject": subject, "facts": facts},
             headers={"x-api-key": settings.trevor_api_key}, timeout=180)
    r.raise_for_status()
    return r.json()
