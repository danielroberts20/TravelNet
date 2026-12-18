"""Drift guards for the Prefect registry and schedules (audit 2026-12-17)."""
import ast
from pathlib import Path

from config.schedules import FIXED_TIMEZONES, SCHEDULE_CONFIGS

APP = Path(__file__).resolve().parents[1] / "app"


def _registry_keys() -> set[str]:
    tree = ast.parse((APP / "deployments.py").read_text())
    for node in ast.walk(tree):
        if isinstance(node, ast.Assign) and any(getattr(t, "id", "") == "FLOW_REGISTRY" for t in node.targets):
            return {k.value for k in node.value.keys}
    raise AssertionError("FLOW_REGISTRY not found in deployments.py")


def test_registry_and_schedule_keys_match():
    registry = _registry_keys()
    schedules = set(SCHEDULE_CONFIGS)
    assert registry == schedules, (
        f"in registry only: {sorted(registry - schedules)}; in schedules only: {sorted(schedules - registry)}"
    )


def test_fixed_timezones_only_name_real_deployments():
    assert set(FIXED_TIMEZONES) <= set(SCHEDULE_CONFIGS)


def test_every_schedule_entry_is_a_cron_and_a_description():
    for name, (cron, desc) in SCHEDULE_CONFIGS.items():
        assert cron is None or len(cron.split()) == 5, name
        assert desc.strip(), name
