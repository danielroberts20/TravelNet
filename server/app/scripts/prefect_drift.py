"""Prefect drift report: what the server holds versus what the code registers.

Run inside the worker container (it imports every flow, so it is not a test):

    docker exec server-prefect-worker-1 python scripts/prefect_drift.py            # report only
    docker exec server-prefect-worker-1 python scripts/prefect_drift.py --delete   # also delete the extras

Reports
  * stale deployments: on the server but no longer in FLOW_REGISTRY (serve() never deletes them)
  * orphan flows: flow objects on the server with no deployment AND no @flow(name=...) in the code (sub-flows
    such as "Compute Daily Summary - Journal" have no deployment but are in use, so they are not orphans)
  * missing deployments: registered in code but absent on the server (the worker is not serving them)
Exit status is 1 when anything is found, so it can be wired into a check later.
"""
from __future__ import annotations

import ast
import os
import sys
from pathlib import Path

import requests

APP = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(APP))   # so `python scripts/prefect_drift.py` finds the app modules

from deployments import FLOW_REGISTRY  # noqa: E402

API = os.environ.get("PREFECT_API_URL", "http://prefect-server:4200/api").rstrip("/")
_auth = os.environ.get("PREFECT_API_AUTH_STRING", "")
AUTH = tuple(_auth.split(":", 1)) if ":" in _auth else None


def _post(path: str, body: dict | None = None):
    r = requests.post(f"{API}{path}", auth=AUTH, json=body or {}, timeout=30)
    r.raise_for_status()
    return r.json()


def declared_flow_names(app_dir: Path = APP) -> set[str]:
    """Every name given to a flow decorator in the code, deployed or not (a sub-flow is declared but not deployed)."""
    names: set[str] = set()
    for path in app_dir.rglob("*.py"):
        if "tests" in path.parts:
            continue
        try:
            tree = ast.parse(path.read_text(encoding="utf-8"))
        except (SyntaxError, UnicodeDecodeError):
            continue
        for node in ast.walk(tree):
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                for dec in node.decorator_list:
                    if isinstance(dec, ast.Call) and getattr(dec.func, "id", getattr(dec.func, "attr", "")) == "flow":
                        for kw in dec.keywords:
                            if kw.arg == "name" and isinstance(kw.value, ast.Constant):
                                names.add(kw.value.value)
    return names


def find_drift(live_deployments: list[dict], live_flows: list[dict], registered_names: set[str],
               declared_names: set[str] | None = None) -> dict:
    """Pure comparison, kept separate so it can be tested without a server."""
    dep_flow_ids = {d["flow_id"] for d in live_deployments}
    declared = declared_names if declared_names is not None else registered_names
    return {
        "stale_deployments": sorted((d["name"], d["id"]) for d in live_deployments if d["name"] not in registered_names),
        "orphan_flows": sorted((f["name"], f["id"]) for f in live_flows
                               if f["id"] not in dep_flow_ids and f["name"] not in declared),
        "missing_deployments": sorted(registered_names - {d["name"] for d in live_deployments}),
    }


def main(argv: list[str]) -> int:
    registered = {flow.name for flow in FLOW_REGISTRY.values()}
    drift = find_drift(_post("/deployments/filter", {"limit": 200}), _post("/flows/filter", {"limit": 200}),
                       registered, declared_flow_names())
    for key, items in drift.items():
        print(f"{key}: {len(items)}")
        for item in items:
            print("   ", item[0] if isinstance(item, tuple) else item)
    if "--delete" in argv:
        for _, dep_id in drift["stale_deployments"]:
            requests.delete(f"{API}/deployments/{dep_id}", auth=AUTH, timeout=30).raise_for_status()
        for _, flow_id in drift["orphan_flows"]:
            requests.delete(f"{API}/flows/{flow_id}", auth=AUTH, timeout=30).raise_for_status()
        print("deleted the stale deployments and orphan flows listed above")
    return 1 if any(drift.values()) else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
