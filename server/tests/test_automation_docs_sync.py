"""
Tests for automation/docs_sync.py and the sync-automation-docs flow. Synthetic data only; the docs repo's tools are
replaced by a fake `run`, and GitHub by httpx.MockTransport, so nothing leaves the machine.
"""
import json
import plistlib
import subprocess
import textwrap
from pathlib import Path

import httpx
import pytest

from automation import docs_sync, store
from automation.docs_sync import DocsSyncError, GitHub, changes, secret_hits, sync

MAIN = "a" * 40


def _checkout(tmp_path: Path, sha: str = MAIN) -> Path:
    src = tmp_path / "docs-src"
    (src / "tools").mkdir(parents=True)
    (src / "tools" / "private_terms.txt").write_text("# none\n")
    (src / "docs").mkdir()
    (src / "docs" / "index.md").write_text("---\naudience: public\n---\n# Home\n")
    (src / "mkdocs.yml").write_text("nav: []\n")
    (src / ".git" / "refs" / "heads").mkdir(parents=True)
    (src / ".git" / "HEAD").write_text("ref: refs/heads/main\n")
    (src / ".git" / "refs" / "heads" / "main").write_text(sha + "\n")
    return src


def _app(tmp_path: Path) -> Path:
    app = tmp_path / "app"
    (app / "config").mkdir(parents=True)
    (app / "deployments.py").write_text("FLOW_REGISTRY = {}\n")
    (app / "config" / "schedules.py").write_text("SCHEDULE_CONFIGS = {}\nFIXED_TIMEZONES = {}\n")
    return app


def _store(tmp_path: Path) -> Path:
    root = tmp_path / "store"
    wf = {"WFWorkflowActions": [{"WFWorkflowActionIdentifier": "is.workflow.actions.exit",
                                 "WFWorkflowActionParameters": {}}],
          "WFWorkflowIcon": {"WFWorkflowIconStartColor": 255, "WFWorkflowIconGlyphNumber": 59794}}
    store.save_upload(plistlib.dumps(wf, fmt=plistlib.FMT_BINARY), "Stop Now.shortcut", root=root)
    return root


class FakeRun:
    """Stands in for subprocess.run: records commands and fakes the docs tools' output."""

    def __init__(self, fail: str | None = None, leak: bool = False):
        self.calls, self.fail, self.leak = [], fail, leak

    def __call__(self, cmd, cwd=None, **kw):
        self.calls.append(cmd)
        joined = " ".join(str(c) for c in cmd)
        if self.fail and self.fail in joined:
            return subprocess.CompletedProcess(cmd, 1, "boom", "")
        if "prepare.py" in joined:
            root = Path(cmd[cmd.index("--root") + 1])
            staged = root / "out" / "stage-public" / "docs"
            staged.mkdir(parents=True, exist_ok=True)
            (staged / "index.md").write_text("# Home\n")
        if "guard_public.py" in joined and self.leak:
            return subprocess.CompletedProcess(cmd, 1, "LEAK x\n", "")
        return subprocess.CompletedProcess(cmd, 0, "", "")


# ── pieces ─────────────────────────────────────────────────────────────────────────────────────────


def test_secret_hits():
    assert secret_hits("Authorization: Bearer " + "Ab3" * 12) == {"bearer token": 1}
    assert secret_hits("«redacted: bearer token, 40 characters» and /upload/x") == {}


def test_changes_only_in_managed_paths(tmp_path):
    old, new = tmp_path / "old", tmp_path / "new"
    for root in (old, new):
        (root / "docs" / "automation").mkdir(parents=True)
        (root / "docs" / "other.md").write_text("same")
    (old / "docs" / "other.md").write_text("different but not managed")
    (old / "docs" / "automation" / "gone.md").write_text("x")
    (old / "docs" / "automation" / "kept.md").write_text("x")
    (new / "docs" / "automation" / "kept.md").write_text("x")
    (new / "docs" / "automation" / "new.md").write_text("y")
    (new / "automation").mkdir()
    (new / "automation" / "catalogue.json").write_text("{}")
    assert changes(old, new) == {"automation/catalogue.json": b"{}", "docs/automation/gone.md": None,
                                 "docs/automation/new.md": b"y"}


def test_commit_of_packed_refs(tmp_path):
    src = tmp_path / "s"
    (src / ".git").mkdir(parents=True)
    (src / ".git" / "HEAD").write_text("ref: refs/heads/main\n")
    (src / ".git" / "packed-refs").write_text(f"# pack\n{MAIN} refs/heads/main\n")
    assert docs_sync.commit_of(src) == MAIN
    assert docs_sync.commit_of(tmp_path / "missing") is None


# ── a run ──────────────────────────────────────────────────────────────────────────────────────────


def test_off_and_bad_mode(tmp_path):
    assert sync("off", tmp_path, tmp_path) == {"mode": "off"}
    with pytest.raises(DocsSyncError):
        sync("loud", tmp_path, tmp_path)


def test_missing_checkout(tmp_path):
    with pytest.raises(DocsSyncError, match="missing"):
        sync("shadow", tmp_path / "nope", _app(tmp_path))


def test_shadow_reports_and_then_settles(tmp_path):
    src, app, root = _checkout(tmp_path), _app(tmp_path), _store(tmp_path)
    run = FakeRun()
    out = sync("shadow", src, app, root, run=run)
    assert out["status"] == "shadow" and out["paths"] == ["automation/catalogue.json"]
    assert any("lint_sources.py" in " ".join(c) for c in run.calls)
    assert any("guard_public.py" in " ".join(c) for c in run.calls)
    # Once the docs hold the same catalogue, there is nothing to do.
    (src / "automation").mkdir()
    from automation import catalogue
    (src / "automation" / "catalogue.json").write_text(catalogue.dumps(catalogue.build(app, root, [])))
    assert sync("shadow", src, app, root, run=FakeRun())["status"] == "unchanged"


def test_a_failed_check_or_leak_stops_the_run(tmp_path):
    src, app, root = _checkout(tmp_path), _app(tmp_path), _store(tmp_path)
    with pytest.raises(DocsSyncError, match="lint_sources"):
        sync("live", src, app, root, "o/r", "t", run=FakeRun(fail="lint_sources"))
    with pytest.raises(DocsSyncError, match="public scan"):
        sync("live", src, app, root, "o/r", "t", run=FakeRun(leak=True))


def test_a_secret_in_the_catalogue_stops_the_run(tmp_path, monkeypatch):
    src, app, root = _checkout(tmp_path), _app(tmp_path), _store(tmp_path)
    monkeypatch.setattr(docs_sync.catalogue, "dumps", lambda c: "Bearer " + "Ab3" * 12)
    with pytest.raises(DocsSyncError, match="secret"):
        sync("shadow", src, app, root, run=FakeRun())


class FakeGitHub:
    def __init__(self, main=MAIN):
        self.main, self.calls = main, []

    def main_sha(self):
        return self.main

    def commit_files(self, base, files, message):
        self.calls.append(("commit", base, sorted(files)))
        return "c" * 40

    def point_branch(self, sha):
        self.calls.append(("branch", sha))

    def open_pr(self, title, body):
        self.calls.append(("pr", title))
        return "https://example.invalid/pr/1", True


def test_live_opens_a_pr(tmp_path):
    src, app, root = _checkout(tmp_path), _app(tmp_path), _store(tmp_path)
    gh = FakeGitHub()
    out = sync("live", src, app, root, "o/r", "t", run=FakeRun(), github=gh)
    assert out["status"] == "pr_opened"
    assert gh.calls[0] == ("commit", MAIN, ["automation/catalogue.json"])
    assert gh.calls[1] == ("branch", "c" * 40)


def test_live_skips_when_the_checkout_lags_main(tmp_path):
    src, app, root = _checkout(tmp_path, sha="b" * 40), _app(tmp_path), _store(tmp_path)
    gh = FakeGitHub()
    assert sync("live", src, app, root, "o/r", "t", run=FakeRun(), github=gh)["status"] == "skipped"
    assert gh.calls == []


def test_live_needs_repo_and_token(tmp_path):
    src, app, root = _checkout(tmp_path), _app(tmp_path), _store(tmp_path)
    with pytest.raises(DocsSyncError, match="DOCS_REPO_TOKEN"):
        sync("live", src, app, root, None, None, run=FakeRun())


# ── GitHub client ──────────────────────────────────────────────────────────────────────────────────


def _github(handler) -> tuple[GitHub, list]:
    seen = []

    def wrapped(request: httpx.Request):
        seen.append((request.method, request.url.path, json.loads(request.content or b"null"),
                     request.headers.get("authorization")))
        return handler(request)
    return GitHub("o/docs", "tok", httpx.Client(transport=httpx.MockTransport(wrapped))), seen


def test_github_commit_branch_and_pr():
    def handler(req):
        p = req.url.path
        if p.endswith("/git/ref/heads/main"):
            return httpx.Response(200, json={"object": {"sha": MAIN}})
        if "/git/commits/" in p:
            return httpx.Response(200, json={"tree": {"sha": "t1"}})
        if p.endswith("/git/blobs"):
            return httpx.Response(201, json={"sha": "b1"})
        if p.endswith("/git/trees"):
            return httpx.Response(201, json={"sha": "t2"})
        if p.endswith("/git/commits"):
            return httpx.Response(201, json={"sha": "c1"})
        if req.method == "PATCH":
            return httpx.Response(422, json={})
        if p.endswith("/git/refs"):
            return httpx.Response(201, json={})
        if req.method == "GET" and p.endswith("/pulls"):
            return httpx.Response(200, json=[])
        if p.endswith("/pulls"):
            return httpx.Response(201, json={"html_url": "https://example.invalid/pr/2"})
        return httpx.Response(500)
    gh, seen = _github(handler)
    assert gh.main_sha() == MAIN
    assert gh.commit_files(MAIN, {"a.md": b"x", "gone.md": None}, "m") == "c1"
    tree = next(body for m, p, body, _ in seen if p.endswith("/git/trees"))
    assert tree["base_tree"] == "t1"
    assert {"path": "gone.md", "mode": "100644", "type": "blob", "sha": None} in tree["tree"]
    gh.point_branch("c1")
    assert seen[-1][1].endswith("/git/refs") and seen[-1][2]["ref"] == "refs/heads/auto/automation-sync"
    assert gh.open_pr("t", "b") == ("https://example.invalid/pr/2", True)
    assert all(auth == "Bearer tok" for *_, auth in seen)


def test_github_reuses_an_open_pr_and_reports_errors_without_the_token():
    gh, _ = _github(lambda req: httpx.Response(200, json=[{"html_url": "https://example.invalid/pr/3"}]))
    assert gh.open_pr("t", "b") == ("https://example.invalid/pr/3", False)
    gh, _ = _github(lambda req: httpx.Response(403, json={}))
    with pytest.raises(DocsSyncError) as e:
        gh.main_sha()
    assert "tok" not in str(e.value) and "403" in str(e.value)


# ── registration ───────────────────────────────────────────────────────────────────────────────────


def test_flow_is_scheduled_and_registered():
    from config.schedules import SCHEDULE_CONFIGS
    assert SCHEDULE_CONFIGS["sync-automation-docs"][0] == "10 5 * * *"
    deployments = (Path(__file__).resolve().parents[1] / "app" / "deployments.py").read_text()
    assert '"sync-automation-docs":        sync_automation_docs_flow' in deployments
    import config.general as cfg
    assert cfg.AUTOMATION_DOCS_PR == "shadow"
