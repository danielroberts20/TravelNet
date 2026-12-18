"""
docs_index/build.py
~~~~~~~~~~~~~~~~~~~
Build the PUBLIC edition of the docs from the read-only checkout, scan it, split it, and push it to Trevor.

The docs repository's own tools do the work that must match the published site: `tools/prepare.py public` (drops
internal pages and internal blocks) and `tools/guard_public.py` (the private-term and address scan that gates every
docs PR). They run on a temporary copy because the checkout is mounted read-only. Any scan hit stops the run and
nothing is sent. Only the staged public Markdown is read after that.
"""

from __future__ import annotations

import logging
import pathlib
import shutil
import subprocess
import sys
import tempfile
from typing import Optional

import httpx

from config.settings import settings
from docs_index.split import split_page

logger = logging.getLogger(__name__)


class DocsIndexError(RuntimeError):
    pass


def commit_of(src: pathlib.Path) -> Optional[str]:
    """The checked-out commit, read from .git without needing git in the container."""
    git = src / ".git"
    try:
        head = (git / "HEAD").read_text().strip()
        if not head.startswith("ref: "):
            return head[:12]
        ref = head[5:]
        p = git / ref
        if p.exists():
            return p.read_text().strip()[:12]
        for line in (git / "packed-refs").read_text().splitlines():
            if line.endswith(" " + ref):
                return line.split()[0][:12]
    except OSError:
        return None
    return None


def branch_of(src: pathlib.Path) -> Optional[str]:
    """The checked-out branch name, or None when HEAD is detached or unreadable."""
    try:
        head = (src / ".git" / "HEAD").read_text().strip()
    except OSError:
        return None
    prefix = "ref: refs/heads/"
    return head[len(prefix):] if head.startswith(prefix) else None


def stage_public(src: pathlib.Path, work: pathlib.Path, run=subprocess.run) -> pathlib.Path:
    """Copy the checkout (no .git, no build output), run prepare.py public, then guard_public.py. Returns the staged
    docs folder. Raises DocsIndexError on a failed build or any scan hit."""
    copy = work / "docs-src"
    shutil.copytree(src, copy, ignore=shutil.ignore_patterns(".git", "out", "site", ".build-*", "__pycache__"))
    prep = run([sys.executable, str(copy / "tools" / "prepare.py"), "public", "--root", str(copy)],
               capture_output=True, text=True, timeout=300)
    if prep.returncode != 0:
        raise DocsIndexError(f"prepare.py public failed: {(prep.stderr or prep.stdout)[-300:]}")
    staged = copy / "out" / "stage-public" / "docs"
    if not staged.is_dir():
        raise DocsIndexError("prepare.py public produced no staged docs")
    # The scan reads text files, so (as in the docs checks) scan .txt copies of the staged Markdown.
    scan = work / "scan"
    for md in staged.rglob("*.md"):
        dest = scan / md.relative_to(staged).with_suffix(".txt")
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(md, dest)
    guard = run([sys.executable, str(copy / "tools" / "guard_public.py"), str(scan)],
                capture_output=True, text=True, timeout=300)
    if guard.returncode != 0:
        hits = [l for l in (guard.stdout or "").splitlines() if l.startswith("LEAK")]
        # Name the pages (not the matched text, which is the leak) and the branch: on 2026-12-15 the nightly
        # flows failed for two nights because this checkout sat on a stale feature branch, and the message
        # gave no way to tell. The runtime checkout must be on main.
        pages = sorted({l.split()[1].rstrip(":") for l in hits if len(l.split()) > 1})[:5]
        branch = branch_of(src)
        where = f"; checkout is on branch {branch!r} (the runtime checkout must be on main)" if branch not in (None, "main") else ""
        raise DocsIndexError(f"public scan found {len(hits)} hit(s) in {', '.join(pages) or 'unknown pages'}{where}; nothing was sent to Trevor")
    return staged


def sections_from(staged: pathlib.Path, site_url: str, max_words: int) -> list[dict]:
    out = []
    for md in sorted(staged.rglob("*.md")):
        rel = md.relative_to(staged).as_posix()
        out += split_page(rel, md.read_text(encoding="utf-8"), site_url, max_words=max_words)
    ids = [s["id"] for s in out]
    if len(ids) != len(set(ids)):
        raise DocsIndexError("duplicate section ids")
    return out


def push(sections: list[dict]) -> dict:
    if not sections:
        raise DocsIndexError("no sections to send (refusing an empty reconcile)")
    resp = httpx.post(f"{settings.trevor_url}/ingest/docs", json={"sections": sections, "reconcile": True},
                      headers={"x-api-key": settings.trevor_api_key}, timeout=600)
    if resp.status_code != 200:
        raise DocsIndexError(f"Trevor /ingest/docs returned {resp.status_code}: {resp.text[:200]}")
    return resp.json()


def build_and_push(src: pathlib.Path, site_url: str, max_words: int, run=subprocess.run, send=push) -> dict:
    if not (src / "tools" / "prepare.py").exists():
        raise DocsIndexError(f"no docs checkout at {src} (is the read-only mount in place?)")
    with tempfile.TemporaryDirectory() as tmp:
        staged = stage_public(src, pathlib.Path(tmp), run=run)
        sections = sections_from(staged, site_url, max_words)
    result = send(sections)
    return {"commit": commit_of(src), "pages": len({s["page"] for s in sections}), "sections": len(sections),
            "embedded": result.get("embedded"), "refreshed": result.get("refreshed"), "deleted": result.get("deleted")}
