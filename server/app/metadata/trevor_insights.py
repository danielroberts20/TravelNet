"""
metadata/trevor_insights.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~
The runtime state of Trevor-powered insights: the master switch, the per-feature toggles and the monthly limits.

Everything here is a runtime-editable setting (Dashboard Config page, no restart). Trevor reads it through
GET /metadata/trevor-insights and treats an unreachable or unreadable answer as OFF, so a failure never spends money.
A feature is on only when the master switch AND its own toggle are on.
"""
from __future__ import annotations

from config.editable import get_value

FEATURES = ("brief", "anomaly", "explain", "triage", "finance")


def insights_state() -> dict:
    enabled = bool(get_value("TREVOR_INSIGHTS_ENABLED", False))
    features = {f: enabled and bool(get_value(f"TREVOR_INSIGHT_{f.upper()}", True)) for f in FEATURES}
    return {
        "enabled": enabled,
        "features": features,
        "soft_limit_usd": float(get_value("TREVOR_INSIGHTS_SOFT_LIMIT_USD", 3.0)),
        "hard_limit_usd": float(get_value("TREVOR_INSIGHTS_HARD_LIMIT_USD", 5.0)),
    }
