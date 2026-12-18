from config import editable as ed
from metadata.trevor_insights import FEATURES, insights_state


def set_vals(monkeypatch, **vals):
    for k, v in vals.items():
        monkeypatch.setitem(ed._EDITABLE[k], "value", v)


def test_everything_is_off_by_default():
    st = insights_state()
    assert st["enabled"] is False and not any(st["features"].values())
    assert set(st["features"]) == set(FEATURES)


def test_a_feature_needs_the_master_switch_and_its_own_toggle(monkeypatch):
    set_vals(monkeypatch, TREVOR_INSIGHTS_ENABLED=True, TREVOR_INSIGHT_ANOMALY=False)
    st = insights_state()
    assert st["enabled"] and st["features"]["brief"] and not st["features"]["anomaly"]
    set_vals(monkeypatch, TREVOR_INSIGHTS_ENABLED=False)
    assert not any(insights_state()["features"].values())


def test_limits_are_numbers_and_start_small():
    st = insights_state()
    assert 0 < st["soft_limit_usd"] < st["hard_limit_usd"] <= 10
