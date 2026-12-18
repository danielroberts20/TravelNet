"""find_drift is a pure comparison; the script itself needs a live server and is not run in tests."""
import sys
import types
from pathlib import Path
from unittest.mock import patch

# The script imports deployments (every flow); stub it so the comparison can be tested alone.
with patch.dict(sys.modules, {"deployments": types.SimpleNamespace(FLOW_REGISTRY={})}):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "app" / "scripts"))
    import prefect_drift


def test_reports_stale_orphan_and_missing():
    deps = [{"id": "d1", "name": "Keep", "flow_id": "f1"}, {"id": "d2", "name": "Removed", "flow_id": "f2"}]
    flows = [{"id": "f1", "name": "Keep"}, {"id": "f2", "name": "Removed"}, {"id": "f3", "name": "Orphan"}]
    out = prefect_drift.find_drift(deps, flows, {"Keep", "Brand New"})
    assert out["stale_deployments"] == [("Removed", "d2")]
    assert out["orphan_flows"] == [("Orphan", "f3")]
    assert out["missing_deployments"] == ["Brand New"]


def test_clean_state_is_empty():
    deps = [{"id": "d1", "name": "Keep", "flow_id": "f1"}]
    out = prefect_drift.find_drift(deps, [{"id": "f1", "name": "Keep"}], {"Keep"})
    assert not any(out.values())


def test_subflows_declared_in_code_are_not_orphans():
    deps = [{"id": "d1", "name": "Keep", "flow_id": "f1"}]
    flows = [{"id": "f1", "name": "Keep"}, {"id": "f2", "name": "Used As Subflow"}, {"id": "f3", "name": "Gone"}]
    out = prefect_drift.find_drift(deps, flows, {"Keep"}, {"Keep", "Used As Subflow"})
    assert out["orphan_flows"] == [("Gone", "f3")]


def test_declared_flow_names_reads_decorators(tmp_path):
    (tmp_path / "a.py").write_text('from prefect import flow\n@flow(\n    name="Multi Line",\n)\ndef f(): pass\n@flow(name="One")\ndef g(): pass\n')
    assert prefect_drift.declared_flow_names(tmp_path) == {"Multi Line", "One"}
