"""
Tests for automation/scan.py, describe.py, flows.py and catalogue.py.

All inputs are synthetic and built here: no real shortcut, host, key or term appears in this file. The fake secrets
are made of repeated or obviously fake characters, assembled at run time so the repo's own secret scanners stay quiet.
"""
import json
import plistlib
import textwrap
from pathlib import Path

import pytest

from automation import catalogue, store
from automation.describe import Describer, count_steps
from automation.flows import FlowReader
from automation.scan import Scanner, load_private_terms

FAKE_TOKEN = "Ab3" * 12                     # 36 characters, letters and digits, high enough entropy
FAKE_HOST = "box." + "example-private" + ".ts.net"


def _act(ident: str, **params) -> dict:
    if "." not in ident:
        ident = "is.workflow.actions." + ident
    return {"WFWorkflowActionIdentifier": ident, "WFWorkflowActionParameters": params}


def _tokens(string: str, *variables: str) -> dict:
    """A WFTextTokenString with a named variable at each OBJ placeholder."""
    atts, pos = {}, 0
    for name in variables:
        pos = string.index("￼", pos)
        atts[f"{{{pos}, 1}}"] = {"Type": "Variable", "VariableName": name}
        pos += 1
    return {"WFSerializationType": "WFTextTokenString", "Value": {"string": string, "attachmentsByRange": atts}}


def _workflow(actions: list, color: int = 4282601983, glyph: int = 59794) -> dict:
    return {
        "WFWorkflowActions": actions,
        "WFWorkflowClientVersion": "1000",
        "WFWorkflowIcon": {"WFWorkflowIconStartColor": color, "WFWorkflowIconGlyphNumber": glyph},
        "WFWorkflowTypes": ["Watch"],
    }


def _plist(workflow: dict) -> bytes:
    return plistlib.dumps(workflow, fmt=plistlib.FMT_BINARY)


UPLOAD_ACTIONS = [
    _act("comment", WFCommentActionText="send it to " + FAKE_HOST),
    _act("dk.simonbs.DataJar.GetValueIntent", keyPath="TRAVELNET_URL"),
    _act("setvariable", WFVariableName="BASE"),
    _act("ask", WFInputType="Number", WFAskActionPrompt="How much cash?"),
    _act("setvariable", WFVariableName="Amount"),
    _act("conditional", WFControlFlowMode=0, WFCondition=2, WFNumberValue=0,
         WFInput={"Type": "Variable", "Variable": {"WFSerializationType": "WFTextTokenAttachment",
                                                   "Value": {"Type": "Variable", "VariableName": "Amount"}}}),
    _act("downloadurl", WFHTTPMethod="POST", WFURL=_tokens("￼/upload/transaction/cash", "BASE"),
         WFHTTPBodyType="JSON",
         WFJSONValues={"WFSerializationType": "WFDictionaryFieldValue", "Value": {"WFDictionaryFieldValueItems": [
             {"WFKey": "amount", "WFValue": _tokens("￼", "Amount")},
             {"WFKey": "note", "WFValue": "lunch at the secret beach"},
         ]}}),
    _act("conditional", WFControlFlowMode=1),
    _act("notification", WFNotificationActionTitle="Nothing sent"),
    _act("conditional", WFControlFlowMode=2),
]


# ── scan ───────────────────────────────────────────────────────────────────────────────────────────


class TestScan:
    def test_secrets_are_found_and_redacted(self):
        s = Scanner()
        text = f"Authorization: Bearer {FAKE_TOKEN}"
        assert s.kinds(text)["bearer token"] == 1
        out = s.redact(text)
        assert FAKE_TOKEN not in out and "«redacted: bearer token" in out

    def test_private_hits_kept_unless_asked(self):
        s = Scanner()
        text = f"ssh to {FAKE_HOST}"
        assert s.kinds(text)["tailnet"] == 1
        assert FAKE_HOST in s.redact(text)
        assert FAKE_HOST not in s.redact(text, private_too=True)

    def test_private_terms(self, tmp_path):
        p = tmp_path / "terms.txt"
        p.write_text("# comment\nZanzibarville\n\n")
        terms = load_private_terms(p)
        assert terms == ["Zanzibarville"]
        assert Scanner(terms).kinds("near zanzibarville today")["private term"] == 1
        assert load_private_terms(tmp_path / "missing.txt") == []

    def test_plain_words_and_uuids_are_clean(self):
        s = Scanner()
        assert not s.kinds("WFCoercionVariableAggrandizement")
        assert not s.kinds("3F2504E0-4F89-41D3-9A0C-0305E82C3301")
        assert not s.kinds("/upload/transaction/cash")

    def test_uuid_does_not_shift_redaction(self):
        s = Scanner()
        text = "3F2504E0-4F89-41D3-9A0C-0305E82C3301 then " + "aB3dE5gH7jK9mN1pQ2rS4tU6vW8xY0z"   # 31 distinct: random-looking
        out = s.redact(text)
        assert out.startswith("3F2504E0-4F89-41D3-9A0C-0305E82C3301 then «redacted")

    def test_structural_keys_are_skipped(self):
        s = Scanner()
        value = {"UUID": "x9" * 20, "crossDeviceItemID": "Zq8" * 30, "text": "hello"}
        assert not s.kinds_in(value)
        assert s.kinds_in({"text": f"Bearer {FAKE_TOKEN}"})["bearer token"] == 1


# ── describe ───────────────────────────────────────────────────────────────────────────────────────


class TestDescribe:
    def test_public_outline_hides_typed_text(self):
        d = Describer(Scanner())
        steps = d.outline(UPLOAD_ACTIONS, "public")
        flat = json.dumps(steps)
        for secret in ("How much cash", "secret beach", "Nothing sent", "example-private"):
            assert secret not in flat
        assert "/upload/transaction/cash" in flat
        assert "POST /upload/transaction/cash" in d.endpoints
        assert d.datajar_keys == {"TRAVELNET_URL"}
        assert d.review == set()

    def test_internal_outline_keeps_text(self):
        d = Describer(Scanner())
        flat = json.dumps(d.outline(UPLOAD_ACTIONS, "internal"))
        assert "How much cash" in flat and "Nothing sent" in flat

    def test_nesting(self):
        steps = Describer(Scanner()).outline(UPLOAD_ACTIONS, "public")
        block = next(s for s in steps if s.get("block") == "conditional")
        assert block["text"].startswith("If ⟨Amount⟩ is greater than 0")
        assert [b["label"] for b in block["branches"]] == [None, "Otherwise"]
        assert count_steps(steps) == len(UPLOAD_ACTIONS) - 2      # Otherwise and End if are not steps

    def test_menu_branches(self):
        acts = [_act("choosefrommenu", WFControlFlowMode=0, WFMenuItems=["a", "b"]),
                _act("choosefrommenu", WFControlFlowMode=1, WFMenuItemTitle="a"),
                _act("exit"),
                _act("choosefrommenu", WFControlFlowMode=1, WFMenuItemTitle="b"),
                _act("choosefrommenu", WFControlFlowMode=2)]
        steps = Describer(Scanner()).outline(acts, "public")
        assert [b["label"] for b in steps[0]["branches"]] == ["Option 1", "Option 2"]

    def test_unknown_and_unbalanced_need_review(self):
        d = Describer(Scanner())
        d.outline([_act("frobnicate"), _act("conditional", WFControlFlowMode=0)], "public")
        assert "unknown action is.workflow.actions.frobnicate" in d.review
        assert "unbalanced control flow" in d.review

    def test_third_party_app(self):
        d = Describer(Scanner())
        steps = d.outline([_act("io.tailscale.ipn.ios.ToggleExitNodeIntent")], "public")
        assert steps[0]["text"] == "Tailscale: toggle exit node"
        assert d.apps == {"Tailscale"}

    def test_new_condition_format(self):
        cond = {"Value": {"WFActionParameterFilterPrefix": 0, "WFActionParameterFilterTemplates": [
            {"WFInput": {"Type": "Variable", "Variable": {"WFSerializationType": "WFTextTokenAttachment",
                                                          "Value": {"Type": "Variable", "VariableName": "X"}}},
             "WFCondition": 100},
            {"WFInput": {"Type": "Variable", "Variable": {"WFSerializationType": "WFTextTokenAttachment",
                                                          "Value": {"Type": "Variable", "VariableName": "Y"}}},
             "WFCondition": 4, "WFConditionalActionString": "private words"},
        ]}}
        steps = Describer(Scanner()).outline([_act("conditional", WFControlFlowMode=0, WFConditions=cond),
                                              _act("conditional", WFControlFlowMode=2)], "public")
        assert steps[0]["text"] == "If ⟨X⟩ has any value or ⟨Y⟩ is …"


# ── flows ──────────────────────────────────────────────────────────────────────────────────────────


def _write(root: Path, rel: str, text: str):
    p = root / rel
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(textwrap.dedent(text))


@pytest.fixture
def app_root(tmp_path):
    root = tmp_path / "app"
    _write(root, "deployments.py", """
        from scheduled_tasks.tidy import tidy_flow
        FLOW_REGISTRY = {"tidy-things": tidy_flow}
    """)
    _write(root, "config/schedules.py", """
        HOUR = 3
        SCHEDULE_CONFIGS = {
            "tidy-things": (f"0 {HOUR} * * *", "Tidy the things"),
            "ghost": (None, "Not registered"),
        }
        FIXED_TIMEZONES = {"tidy-things": "UTC"}
    """)
    _write(root, "scheduled_tasks/tidy.py", '''
        """Module doc."""
        from prefect import flow
        from notifications import send_notification

        def count_old(conn):
            """Count rows older than a week."""
            return conn.execute("SELECT COUNT(*) FROM things WHERE age > 7").fetchone()[0]

        @flow(name="Tidy Things")
        def tidy_flow(dry_run: bool = False):
            """Delete old things, then say so."""
            n = count_old(None)
            if n and not dry_run:
                None.execute("DELETE FROM things WHERE age > 7")
                send_notification("tidied")
    ''')
    return root


class TestFlows:
    def test_registry_and_schedules(self, app_root):
        r = FlowReader(app_root)
        assert r.registry() == {"tidy-things": ("scheduled_tasks.tidy", "tidy_flow")}
        configs, fixed = r.schedules()
        assert configs["tidy-things"]["cron"] == "0 {HOUR} * * *"
        assert fixed == {"tidy-things": "UTC"}

    def test_describe(self, app_root):
        items = {i["slug"]: i for i in FlowReader(app_root).all_flows()}
        tidy = items["tidy-things"]
        assert tidy["name"] == "Tidy Things"
        assert tidy["summary"] == "Delete old things, then say so."
        assert "things" in tidy["tables_read"] and "things" in tidy["tables_written"]
        assert tidy["parameters"][0]["name"] == "dry_run"
        assert tidy["alerts"]
        assert items["ghost"]["review"] == ["scheduled but not in FLOW_REGISTRY"]


# ── catalogue ──────────────────────────────────────────────────────────────────────────────────────

WIDGET = textwrap.dedent("""\
    // Variables used by Scriptable.
    // These must be at the very top of the file. Do not edit.
    // icon-color: deep-blue; icon-glyph: globe;
    const WIDGET_URL = "https://api.example.org/public/widget"
    const CACHE_TTL  = 5 * 60 // 5 minutes

    // ── Fetch with cache ─────────────────────────
    const data = await load()
    // ── Rows ─────────────────────────
    row(data.country)
    row(data.days_travelling)
    if (data._stale) note()
""")


@pytest.fixture
def filled(tmp_path, app_root):
    root = tmp_path / "store"
    store.save_upload(_plist(_workflow(UPLOAD_ACTIONS)), "Upload Cash 2.shortcut", root=root)
    leaky = [_act("downloadurl", WFURL=f"http://{FAKE_HOST}:8000/logs")]
    store.save_upload(_plist(_workflow(leaky, color=-12365313)), "Get Logs.shortcut", archive=True, root=root)
    store.save_upload(WIDGET.encode(), "My Widget.js", root=root)
    return app_root, root


class TestCatalogue:
    def test_items_and_order(self, filled):
        cat = catalogue.build(*filled)
        assert cat["schema"] == catalogue.SCHEMA
        assert [(i["kind"], i["slug"]) for i in cat["items"]] == [
            ("shortcut", "get-logs"), ("shortcut", "upload-cash"), ("scriptable", "my-widget"),
            ("flow", "ghost"), ("flow", "tidy-things")]

    def test_deterministic(self, filled):
        assert catalogue.dumps(catalogue.build(*filled)) == catalogue.dumps(catalogue.build(*filled))

    def test_shortcut_facts(self, filled):
        cash = next(i for i in catalogue.build(*filled)["items"] if i["slug"] == "upload-cash")
        assert cash["public"]["endpoints"] == ["POST /upload/transaction/cash"]
        assert cash["public"]["datajar_keys"] == ["TRAVELNET_URL"]
        assert cash["public"]["surfaces"] == ["Runs on Apple Watch"]
        assert cash["icon"]["glyph"] == 59794
        assert cash["versions"][0]["n"] == 1 and len(cash["versions"][0]["sha256"]) == 12

    def test_comment_host_marks_internal(self, filled):
        # The comment in UPLOAD_ACTIONS names a tailnet host: the item must be internal-only and flagged.
        cash = next(i for i in catalogue.build(*filled)["items"] if i["slug"] == "upload-cash")
        assert cash["scan"]["internal_only"] is True
        assert any(r.startswith("scan: tailnet") for r in cash["review"])
        assert FAKE_HOST not in json.dumps(cash["public"])

    def test_archived_leaky_shortcut(self, filled):
        logs = next(i for i in catalogue.build(*filled)["items"] if i["slug"] == "get-logs")
        assert logs["archived"] is True
        assert logs["scan"]["internal_only"] is True
        assert logs["icon"]["color"] == (-12365313) & 0xFFFFFFFF
        assert FAKE_HOST not in json.dumps(logs["public"])

    def test_widget(self, filled):
        w = next(i for i in catalogue.build(*filled)["items"] if i["kind"] == "scriptable")
        assert w["public"]["routes"] == ["/public/widget"]
        assert w["public"]["fields"] == ["country", "days_travelling"]
        assert w["public"]["refresh_seconds"] == 300
        assert w["public"]["sections"] == ["Fetch with cache", "Rows"]
        assert w["icon"] == {"glyph_name": "globe", "color_name": "deep-blue"}

    def test_no_secret_values_anywhere(self, filled):
        app, root = filled
        store.save_upload(_plist(_workflow([_act("gettext", WFTextActionText=f"Bearer {FAKE_TOKEN}")])),
                          "Leaky.shortcut", root=root)
        text = catalogue.dumps(catalogue.build(app, root))
        assert FAKE_TOKEN not in text
        leaky = next(i for i in json.loads(text)["items"] if i["slug"] == "leaky")
        assert leaky["scan"]["kinds"] == {"bearer token": 1}
