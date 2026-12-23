import json
import sys
from unittest import mock

import config.general
from config.editable import _EDITABLE
from scheduled_tasks import trevor_client


def test_feature_on_reads_the_saved_switch(tmp_path, monkeypatch):
    """A flow process has not loaded the overrides file, so feature_on must do it itself."""
    path = tmp_path / "config_overrides.json"
    path.write_text(json.dumps({"TREVOR_INSIGHTS_ENABLED": True}))
    monkeypatch.setattr(config.general, "OVERRIDES_PATH", path)
    monkeypatch.setattr(config.general, "TREVOR_INSIGHTS_ENABLED", False)
    monkeypatch.setitem(_EDITABLE["TREVOR_INSIGHTS_ENABLED"], "value", False)
    with mock.patch.dict(sys.modules, {"config.logging": mock.MagicMock()}):
        assert trevor_client.feature_on("brief") is True
