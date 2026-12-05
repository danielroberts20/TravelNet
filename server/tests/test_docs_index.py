"""Documentation index for Trevor (docs_index/, flow index-docs-for-trevor): splitting the public pages, the build
with its public leak scan, the push, and the schedule. The privacy point: a scan hit sends nothing."""
import pathlib
import subprocess
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from docs_index import build
from docs_index.split import page_url, service_of, slugify, split_page

APP = pathlib.Path(__file__).resolve().parents[1] / "app"
SITE = "https://docs.example.test"

PAGE = """---
title: Scheduled jobs
description: Every deployment.
audience: public
last_verified: "TravelNet abc123 (2026-12-05)"
---

<div class="demo-banner"><strong>Live demo</strong>: a banner.</div>

# Scheduled jobs

Intro text that explains what this page covers in a few plain words for the reader. Each sentence here adds enough plain words to pass the minimum section size, so the section stays on its own and is indexed with its own heading and link for the reader.

## How scheduling works

Each deployment runs one flow. The cron times are local trip time and change with the timezone of the trip itself. Each sentence here adds enough plain words to pass the minimum section size, so the section stays on its own and is indexed with its own heading and link for the reader.

```mermaid
flowchart LR
  a --> b
```

<!-- a comment that must not be indexed -->

### `query_db` and friends

Tiny.

## Deployments

| Key | Cron |
|---|---|
| backup-db | 0 1 * * * |

The table lists every deployment by key with its cron expression in trip time; manual deployments have no cron and run only when started by hand or by another flow, as described above.
"""


@pytest.mark.parametrize("text, slug", [
    ("How scheduling works", "how-scheduling-works"),
    ("`query_db`", "query_db"),
    ("A: the daily_summary domain", "a-the-daily_summary-domain"),
    ("Draft prompt (`DRAFT_BASE` + style)", "draft-prompt-draft_base-style"),
    ("Café & more!", "cafe-more"),
])
def test_slugs_match_the_site(text, slug):
    assert slugify(text) == slug


def test_repeated_headings_get_numbered_slugs():
    used = {}
    assert [slugify("Notes", used), slugify("Notes", used), slugify("Notes", used)] == ["notes", "notes_1", "notes_2"]


def test_urls_and_services():
    assert page_url("travelnet/reference/jobs.md", SITE + "/") == SITE + "/travelnet/reference/jobs/"
    assert page_url("index.md", SITE) == SITE + "/" and page_url("trevor/index.md", SITE) == SITE + "/trevor/"
    assert service_of("watchdog/overview.md") == "watchdog" and service_of("tour.md") == "platform"


def test_a_page_splits_into_titled_linked_sections_without_diagrams_banners_or_comments():
    secs = split_page("travelnet/reference/jobs.md", PAGE, SITE)
    assert [s["id"] for s in secs] == ["travelnet/reference/jobs#intro", "travelnet/reference/jobs#how-scheduling-works",
                                       "travelnet/reference/jobs#deployments"]
    intro, how, dep = secs
    assert intro["title"] == "Scheduled jobs" and intro["url"] == SITE + "/travelnet/reference/jobs/"
    assert how["title"] == "Scheduled jobs > How scheduling works"
    assert how["url"] == SITE + "/travelnet/reference/jobs/#how-scheduling-works"
    assert "query_db` and friends: Tiny." in how["text"]                   # a tiny section merges into the one before
    assert "| backup-db | 0 1 * * * |" in dep["text"]                        # tables stay
    joined = " ".join(s["text"] for s in secs)
    assert "mermaid" not in joined and "flowchart" not in joined and "banner" not in joined and "comment" not in joined
    assert all(s["service"] == "travelnet" and s["last_verified"] == "TravelNet abc123 (2026-12-05)" for s in secs)


def test_a_long_section_is_split_into_overlapping_parts():
    long = "---\ntitle: T\n---\n\n## Big\n\n" + " ".join(f"w{i}" for i in range(2500))
    secs = split_page("p.md", long, SITE, max_words=1000, overlap=100)
    assert [s["id"] for s in secs] == ["p#big~1", "p#big~2", "p#big~3"]
    assert secs[0]["title"] == "T > Big (1/3)" and secs[1]["text"].split()[0] == "w900"


# ---- build, scan, push --------------------------------------------------------------------------------------------

def _checkout(tmp_path):
    src = tmp_path / "site"
    (src / "tools").mkdir(parents=True)
    (src / "tools" / "prepare.py").write_text("# stand-in")
    (src / "tools" / "guard_public.py").write_text("# stand-in")
    (src / "docs").mkdir()
    (src / ".git" / "refs" / "heads").mkdir(parents=True)
    (src / ".git" / "HEAD").write_text("ref: refs/heads/main\n")
    (src / ".git" / "refs" / "heads" / "main").write_text("0123456789abcdef0123\n")
    return src


def _fake_run(guard_rc=0, prep_rc=0):
    calls = []
    def run(cmd, **kw):
        calls.append(cmd)
        if cmd[1].endswith("prepare.py"):
            root = pathlib.Path(cmd[cmd.index("--root") + 1])
            staged = root / "out" / "stage-public" / "docs" / "travelnet" / "reference"
            staged.mkdir(parents=True, exist_ok=True)
            (staged / "jobs.md").write_text(PAGE)
            return SimpleNamespace(returncode=prep_rc, stdout="", stderr="boom" if prep_rc else "")
        return SimpleNamespace(returncode=guard_rc, stdout="LEAK x: private term\nguard: 1 file(s) scanned, 1 hit(s)"
                               if guard_rc else "guard: 1 file(s) scanned, 0 hit(s)", stderr="")
    run.calls = calls
    return run


def test_build_stages_scans_splits_and_pushes(tmp_path):
    src = _checkout(tmp_path)
    run, sent = _fake_run(), {}
    def send(sections):
        sent["sections"] = sections; return {"embedded": 3, "refreshed": 0, "deleted": 1}
    r = build.build_and_push(src, SITE, 1200, run=run, send=send)
    assert r == {"commit": "0123456789ab", "pages": 1, "sections": 3, "embedded": 3, "refreshed": 0, "deleted": 1}
    assert [c[1].rsplit("/", 1)[1] for c in run.calls] == ["prepare.py", "guard_public.py"]
    assert run.calls[0][2:4] == ["public", "--root"]
    assert not (src / "out").exists()                      # the read-only checkout is never written to


def test_a_scan_hit_sends_nothing(tmp_path):
    send = MagicMock()
    with pytest.raises(build.DocsIndexError, match="1 hit"):
        build.build_and_push(_checkout(tmp_path), SITE, 1200, run=_fake_run(guard_rc=1), send=send)
    assert not send.called


def test_a_failed_build_or_a_missing_checkout_sends_nothing(tmp_path):
    send = MagicMock()
    with pytest.raises(build.DocsIndexError, match="prepare.py public failed"):
        build.build_and_push(_checkout(tmp_path), SITE, 1200, run=_fake_run(prep_rc=1), send=send)
    with pytest.raises(build.DocsIndexError, match="no docs checkout"):
        build.build_and_push(tmp_path / "missing", SITE, 1200, send=send)
    assert not send.called


def test_push_sends_the_full_set_as_a_reconcile_and_refuses_an_empty_one():
    resp = MagicMock(status_code=200); resp.json.return_value = {"embedded": 1}
    with patch.object(build.httpx, "post", return_value=resp) as post, \
         patch.object(build.settings, "trevor_url", "http://trevor:8300"), patch.object(build.settings, "trevor_api_key", "k"):
        assert build.push([{"id": "a"}]) == {"embedded": 1}
        with pytest.raises(build.DocsIndexError):
            build.push([])
    assert post.call_args.args[0] == "http://trevor:8300/ingest/docs"
    assert post.call_args.kwargs["json"] == {"sections": [{"id": "a"}], "reconcile": True}


def test_schedule_registration_and_read_only_mount():
    from config.schedules import SCHEDULE_CONFIGS
    assert SCHEDULE_CONFIGS["index-docs-for-trevor"][0] == "50 4 * * *"
    assert '"index-docs-for-trevor":       index_docs_flow' in (APP / "deployments.py").read_text()
    src = (APP / "scheduled_tasks" / "index_docs.py").read_text()
    assert '@flow(name="index-docs-for-trevor", on_failure=[notify_on_completion], on_crashed=[notify_on_completion]' in src
    compose = (APP.parent / "docker-compose.yml").read_text()
    worker = compose[compose.index("  prefect-worker:"):]
    assert "/home/dan/services/DOCS/site:/docs-src:ro" in worker
