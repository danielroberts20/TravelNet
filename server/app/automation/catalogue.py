"""
automation/catalogue.py
~~~~~~~~~~~~~~~~~~~~~~~
Build `catalogue.json`: one document describing every stored shortcut, every Scriptable script and every Prefect
deployment, for the docs renderer (`tools/gen_automation.py` in the docs repo).

Each item carries `public` facts, `internal` facts, `scan` results and `review` reasons, so the renderer never has to
judge what is safe. The output is deterministic (sorted, no generation time) so an unchanged system produces an
identical file and no docs PR. Plan: docs plans/SHORTCUT_DOCS.md.
"""
from __future__ import annotations

import json
import re
from pathlib import Path

from . import store
from .describe import Describer, count_steps, _ROUTE
from .flows import FlowReader
from .scan import Scanner

SCHEMA = 1

WORKFLOW_TYPES = {
    "WFWorkflowTypeShowInSearch": "Shown in Spotlight and Siri suggestions",
    "Watch": "Runs on Apple Watch",
    "ActionExtension": "In the share sheet",
    "QuickActions": "A Finder quick action (Mac)",
    "MenuBar": "In the menu bar (Mac)",
    "NCWidget": "In the widget",
    "Sleep": "In the sleep focus",
    "ReceivesOnScreenContent": "Receives what is on screen",
}


def _short(sha: str) -> str:
    return sha[:12]


# ── shortcuts ──────────────────────────────────────────────────────────────────────────────────────


def shortcut_item(index: dict, workflow: dict, scanner: Scanner) -> dict:
    actions = workflow.get("WFWorkflowActions") or []
    pub = Describer(scanner)
    public_steps = pub.outline(actions, "public")
    internal = Describer(scanner)
    internal_steps = internal.outline(actions, "internal")

    hits = scanner.kinds_in(actions) + scanner.kinds_in(index.get("name", ""))
    review = sorted(pub.review | internal.review)
    icon = index.get("icon") or {}
    if icon.get("glyph") is None:
        review.append("no icon glyph")
    if hits:
        review.append("scan: " + ", ".join(f"{k} ×{n}" for k, n in sorted(hits.items())))
    n_steps = count_steps(public_steps)
    types = workflow.get("WFWorkflowTypes") or []
    return {
        "kind": "shortcut",
        "slug": index["slug"],
        "name": index["name"],
        "archived": bool(index.get("archived")),
        "icon": icon,
        "versions": [{"n": v["n"], "uploaded_at": v.get("uploaded_at"), "sha256": _short(v["sha256"]),
                      "actions": v.get("actions"), "client": v.get("client")} for v in index.get("versions", [])],
        "public": {
            "steps": public_steps,
            "step_count": n_steps,
            "endpoints": sorted(pub.endpoints),
            "apps": sorted(pub.apps),
            "datajar_keys": sorted(k for k in pub.datajar_keys if pub._name_ok(k)),
            "surfaces": [WORKFLOW_TYPES.get(t, t) for t in types],
            "accepts_input": bool(workflow.get("WFWorkflowInputContentItemClasses")) and "ActionExtension" in types,
        },
        "internal": {
            "steps": internal_steps,
            "datajar_keys": sorted(internal.datajar_keys),
            "literals": internal.literal_count,
        },
        "scan": {"kinds": dict(sorted(hits.items())), "internal_only": bool(hits)},
        "review": review,
    }


# ── Scriptable ─────────────────────────────────────────────────────────────────────────────────────

_SECTION = re.compile(r"^//\s*[─━=\-]{2,}\s*(.+?)\s*[─━=\-]*\s*$", re.M)
_URL_CONST = re.compile(r"""https?://[^\s"'`]+""")
_FIELDS = re.compile(r"\bdata\.([a-z_][a-z0-9_]*)\b")
_TTL = re.compile(r"\bCACHE_TTL\s*=\s*([\d\s*]+)")


def scriptable_item(index: dict, text: str, scanner: Scanner) -> dict:
    hits = scanner.kinds(text)
    sections = [s for s in _SECTION.findall(text)]
    public_sections = [s for s in sections if len(s) <= 60 and not scanner.kinds(s)]
    routes = set()
    for url in _URL_CONST.findall(text):
        path = "/" + url.split("://", 1)[1].split("/", 1)[1] if "/" in url.split("://", 1)[1] else ""
        if path and _ROUTE.match(path.split("?")[0]):
            routes.add(path.split("?")[0])
    ttl = None
    m = _TTL.search(text)
    if m:
        factors = [f for f in m.group(1).replace(" ", "").split("*") if f]
        if factors and all(f.isdigit() for f in factors):
            ttl = 1
            for f in factors:
                ttl *= int(f)
    review = []
    if hits:
        review.append("scan: " + ", ".join(f"{k} ×{n}" for k, n in sorted(hits.items())))
    return {
        "kind": "scriptable",
        "slug": index["slug"],
        "name": index["name"],
        "archived": bool(index.get("archived")),
        "icon": index.get("icon") or {},
        "versions": [{"n": v["n"], "uploaded_at": v.get("uploaded_at"), "sha256": _short(v["sha256"]),
                      "lines": v.get("lines")} for v in index.get("versions", [])],
        "public": {
            "sections": public_sections,
            "routes": sorted(routes),
            "fields": sorted(set(_FIELDS.findall(text)) - {"_cached_at", "_stale", "_no_data"}),
            "refresh_seconds": ttl,
        },
        "internal": {"code": scanner.redact(text)},
        "scan": {"kinds": dict(sorted(hits.items())), "internal_only": bool(hits)},
        "review": review,
    }


# ── flows ──────────────────────────────────────────────────────────────────────────────────────────


def flow_item(raw: dict, scanner: Scanner) -> dict:
    """The flow code is already public (TravelNet is a public repo); scanned anyway, as a backstop."""
    text = json.dumps(raw, ensure_ascii=False)
    hits = scanner.kinds(text)
    review = list(raw.get("review", []))
    if hits:
        review.append("scan: " + ", ".join(f"{k} ×{n}" for k, n in sorted(hits.items())))
    item = {k: v for k, v in raw.items() if k != "review"}
    item["scan"] = {"kinds": dict(sorted(hits.items())), "internal_only": bool(hits)}
    item["review"] = review
    return item


# ── everything ─────────────────────────────────────────────────────────────────────────────────────


def build(app_root: Path | str, store_root: Path | str | None = None, private_terms: list[str] | None = None) -> dict:
    scanner = Scanner(private_terms)
    items: list[dict] = []
    for index in store.list_items(Path(store_root) if store_root else None):
        if not index.get("versions"):
            continue
        content = store.latest_content(index, Path(store_root) if store_root else None)
        if index["kind"] == "shortcut":
            items.append(shortcut_item(index, content, scanner))
        else:
            items.append(scriptable_item(index, content, scanner))
    items += [flow_item(f, scanner) for f in FlowReader(app_root).all_flows()]
    order = {"shortcut": 0, "scriptable": 1, "flow": 2}
    items.sort(key=lambda i: (order[i["kind"]], i["slug"]))
    return {"schema": SCHEMA, "items": items}


def dumps(catalogue: dict) -> str:
    return json.dumps(catalogue, indent=1, sort_keys=True, ensure_ascii=False) + "\n"
