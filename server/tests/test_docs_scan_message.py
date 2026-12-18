"""A failed public scan names the pages and a wrong branch, never the matched text."""
import subprocess
from types import SimpleNamespace

import pytest

from docs_index import build


def fake_run(cmd, **kw):
    if "prepare.py" in str(cmd[1]):
        staged = build_root / "docs-src" / "out" / "stage-public" / "docs"
        staged.mkdir(parents=True, exist_ok=True)
        (staged / "a.md").write_text("x")
        return SimpleNamespace(returncode=0, stdout="", stderr="")
    return SimpleNamespace(returncode=1, stdout="LEAK watchdog/reference/checks.txt: hostname: 'secret.example'  …ctx\nguard: 1 hit(s)", stderr="")


def test_message_names_page_and_branch_but_not_the_hit(tmp_path):
    global build_root
    build_root = tmp_path / "work"
    src = tmp_path / "src"
    (src / ".git").mkdir(parents=True)
    (src / ".git" / "HEAD").write_text("ref: refs/heads/claude/old-feature\n")
    (src / "tools").mkdir()
    with pytest.raises(build.DocsIndexError) as e:
        build.stage_public(src, build_root, run=fake_run)
    msg = str(e.value)
    assert "watchdog/reference/checks.txt" in msg
    assert "claude/old-feature" in msg and "must be on main" in msg
    assert "secret.example" not in msg
    assert "public scan found 1 hit(s)" in msg


def test_branch_of_main_and_detached(tmp_path):
    (tmp_path / ".git").mkdir()
    (tmp_path / ".git" / "HEAD").write_text("ref: refs/heads/main\n")
    assert build.branch_of(tmp_path) == "main"
    (tmp_path / ".git" / "HEAD").write_text("0123456789abcdef\n")
    assert build.branch_of(tmp_path) is None
