"""
automation/docs_sync.py
~~~~~~~~~~~~~~~~~~~~~~~
Propose the Automation docs pages as a pull request to the docs repository (nightly flow sync-automation-docs).

1. Build the catalogue (automation/catalogue.py) from the stored shortcuts and scripts and the flow code.
2. Refuse to go on if the catalogue text still holds anything that looks like a secret (a second net after redaction).
3. Copy the read-only docs checkout, write automation/catalogue.json, run the docs repo's own renderer and checks
   (tools/gen_automation.py, lint_sources.py, gen_indexes.py --check) and the public edition's leak scan.
4. Compare the managed files with the checkout. Nothing changed: stop.
5. Mode `shadow` (the default): log what would change and stop. Mode `live`: commit the changed files through the
   GitHub API onto the branch `auto/automation-sync` (reset from main each run) and open a pull request, or update the
   one already open. Docs main stays protected: a person merges.

No git binary and no credentials on disk: the token (DOCS_REPO_TOKEN, fine-grained, docs repo only, Contents and
Pull requests) is sent only in the Authorization header. Plan: docs plans/SHORTCUT_DOCS.md.
"""
from __future__ import annotations

import base64
import logging
import pathlib
import shutil
import subprocess
import sys
import tempfile

import httpx

from . import catalogue
from .scan import SECRET_PATTERNS, Scanner, load_private_terms

logger = logging.getLogger(__name__)

MODES = ("off", "shadow", "live")
BRANCH = "auto/automation-sync"
MANAGED = ("automation/catalogue.json", "docs/automation/", "mkdocs.yml")
GITHUB_API = "https://api.github.com"
SECRET_KINDS = set(SECRET_PATTERNS) | {"high-entropy string"}


class DocsSyncError(RuntimeError):
    pass


def commit_of(src: pathlib.Path) -> str | None:
    """The checked-out commit (full sha), read from .git without git."""
    git = src / ".git"
    try:
        head = (git / "HEAD").read_text().strip()
        if not head.startswith("ref: "):
            return head
        ref = head[5:]
        if (git / ref).exists():
            return (git / ref).read_text().strip()
        for line in (git / "packed-refs").read_text().splitlines():
            if line.endswith(" " + ref):
                return line.split()[0]
    except OSError:
        return None
    return None


def secret_hits(text: str) -> dict[str, int]:
    """Secret-looking hits in the finished catalogue text (kinds and counts only)."""
    return {k: n for k, n in Scanner().kinds(text).items() if k in SECRET_KINDS}


def _run(cmd: list[str], cwd: pathlib.Path, what: str, run=subprocess.run) -> None:
    res = run(cmd, cwd=cwd, capture_output=True, text=True, timeout=300)
    if res.returncode != 0:
        tail = (res.stdout or "")[-400:] + (res.stderr or "")[-400:]
        raise DocsSyncError(f"{what} failed: {tail.strip()}")


def render(src: pathlib.Path, work: pathlib.Path, catalogue_text: str, run=subprocess.run) -> pathlib.Path:
    """Copy the checkout into `work`, write the catalogue, render and check. Returns the copy's root."""
    from docs_index.build import DocsIndexError, stage_public

    repo = work / "repo"
    shutil.copytree(src, repo, ignore=shutil.ignore_patterns(".git", "out", "site", ".build-*", "__pycache__"))
    (repo / "automation").mkdir(exist_ok=True)
    (repo / "automation" / "catalogue.json").write_text(catalogue_text, encoding="utf-8")
    py = sys.executable
    if (repo / "tools" / "gen_automation.py").exists():
        _run([py, "tools/gen_automation.py"], repo, "gen_automation.py", run)
        _run([py, "tools/gen_automation.py", "--check"], repo, "gen_automation.py --check", run)
    _run([py, "tools/lint_sources.py", "docs"], repo, "lint_sources.py", run)
    _run([py, "tools/gen_indexes.py", "--check"], repo, "gen_indexes.py --check", run)
    try:
        stage_public(repo, work / "public", run=run)
    except DocsIndexError as e:
        raise DocsSyncError(str(e)) from None
    return repo


def changes(src: pathlib.Path, repo: pathlib.Path) -> dict[str, bytes | None]:
    """Managed paths whose content differs: path -> new bytes, or None for a deleted file."""
    def files(root: pathlib.Path) -> dict[str, pathlib.Path]:
        out = {}
        for m in MANAGED:
            p = root / m
            if m.endswith("/"):
                if p.is_dir():
                    out.update({f.relative_to(root).as_posix(): f for f in p.rglob("*") if f.is_file()})
            elif p.is_file():
                out[m] = p
        return out
    old, new = files(src), files(repo)
    diff: dict[str, bytes | None] = {}
    for rel, f in new.items():
        data = f.read_bytes()
        if rel not in old or old[rel].read_bytes() != data:
            diff[rel] = data
    for rel in old.keys() - new.keys():
        diff[rel] = None
    return dict(sorted(diff.items()))


# ── GitHub ─────────────────────────────────────────────────────────────────────────────────────────


class GitHub:
    def __init__(self, repo: str, token: str, client: httpx.Client | None = None):
        self.repo = repo
        self.client = client or httpx.Client(timeout=30)
        self.headers = {"Authorization": f"Bearer {token}", "Accept": "application/vnd.github+json",
                        "X-GitHub-Api-Version": "2022-11-28"}

    def _call(self, method: str, path: str, ok=(200, 201), **kw) -> httpx.Response:
        r = self.client.request(method, f"{GITHUB_API}/repos/{self.repo}{path}", headers=self.headers, **kw)
        if r.status_code not in ok:
            raise DocsSyncError(f"GitHub {method} {path.split('?')[0]}: HTTP {r.status_code}")
        return r

    def main_sha(self) -> str:
        return self._call("GET", "/git/ref/heads/main").json()["object"]["sha"]

    def commit_files(self, base: str, files: dict[str, bytes | None], message: str) -> str:
        tree = self._call("GET", f"/git/commits/{base}").json()["tree"]["sha"]
        entries = []
        for path, data in files.items():
            if data is None:
                entries.append({"path": path, "mode": "100644", "type": "blob", "sha": None})
                continue
            blob = self._call("POST", "/git/blobs", json={"content": base64.b64encode(data).decode(),
                                                          "encoding": "base64"}).json()["sha"]
            entries.append({"path": path, "mode": "100644", "type": "blob", "sha": blob})
        new_tree = self._call("POST", "/git/trees", json={"base_tree": tree, "tree": entries}).json()["sha"]
        return self._call("POST", "/git/commits", json={"message": message, "tree": new_tree,
                                                        "parents": [base]}).json()["sha"]

    def point_branch(self, sha: str) -> None:
        r = self._call("PATCH", f"/git/refs/heads/{BRANCH}", ok=(200, 404, 422), json={"sha": sha, "force": True})
        if r.status_code != 200:
            self._call("POST", "/git/refs", json={"ref": f"refs/heads/{BRANCH}", "sha": sha})

    def open_pr(self, title: str, body: str) -> tuple[str, bool]:
        """(PR URL, created). Reuses the open PR from the branch if there is one."""
        owner = self.repo.split("/")[0]
        found = self._call("GET", f"/pulls?state=open&head={owner}:{BRANCH}").json()
        if found:
            return found[0]["html_url"], False
        pr = self._call("POST", "/pulls", json={"title": title, "head": BRANCH, "base": "main", "body": body}).json()
        return pr["html_url"], True


def _pr_body(cat: dict, files: dict[str, bytes | None]) -> str:
    items = cat["items"]
    review = [i for i in items if i.get("review")]
    internal = [i for i in items if i["scan"]["internal_only"]]
    lines = ["Generated by TravelNet's nightly `sync-automation-docs` flow. Review the pages, then merge.", "",
             f"- {len(items)} items: {sum(i['kind'] == 'shortcut' for i in items)} shortcuts, "
             f"{sum(i['kind'] == 'scriptable' for i in items)} Scriptable, {sum(i['kind'] == 'flow' for i in items)} flows",
             f"- {len(files)} files changed ({sum(v is None for v in files.values())} removed)",
             f"- {len(internal)} internal only, {len(review)} need a manual review", ""]
    if review:
        lines += ["Needs review:", ""] + [f"- {i['kind']} `{i['slug']}`: {'; '.join(i['review'])}" for i in review]
    lines += ["", "Checks run before this was opened: gen_automation --check, lint_sources, gen_indexes --check, "
              "and the public edition's leak scan."]
    return "\n".join(lines)


# ── the whole run ──────────────────────────────────────────────────────────────────────────────────


def sync(mode: str, src: pathlib.Path, app_root: pathlib.Path, store_root: pathlib.Path | None = None,
         repo: str | None = None, token: str | None = None, run=subprocess.run, github: GitHub | None = None) -> dict:
    if mode not in MODES:
        raise DocsSyncError(f"AUTOMATION_DOCS_PR must be one of {', '.join(MODES)}")
    if mode == "off":
        return {"mode": "off"}
    if not (src / "tools").is_dir():
        raise DocsSyncError("the docs checkout is missing")
    cat = catalogue.build(app_root, store_root, load_private_terms(src / "tools" / "private_terms.txt"))
    text = catalogue.dumps(cat)
    hits = secret_hits(text)
    if hits:
        raise DocsSyncError(f"the catalogue still looks like it holds a secret ({hits}); nothing was sent")
    with tempfile.TemporaryDirectory(prefix="automation-docs-") as tmp:
        repo_copy = render(src, pathlib.Path(tmp), text, run)
        files = changes(src, repo_copy)
    result = {"mode": mode, "items": len(cat["items"]), "changed": len(files),
              "review": sum(1 for i in cat["items"] if i.get("review"))}
    if not files:
        return {**result, "status": "unchanged"}
    if mode == "shadow":
        logger.info("Shadow mode: would propose %d changed file(s): %s", len(files), ", ".join(list(files)[:20]))
        return {**result, "status": "shadow", "paths": list(files)[:20]}
    if not (repo and token):
        raise DocsSyncError("live mode needs DOCS_REPO and DOCS_REPO_TOKEN")
    gh = github or GitHub(repo, token)
    main = gh.main_sha()
    checkout = commit_of(src)
    if checkout != main:
        # The checkout is pulled by a host cron; rendering from an older one could undo newer edits.
        return {**result, "status": "skipped", "reason": "docs checkout is not at main yet"}
    sha = gh.commit_files(main, files, "Automation docs: update from TravelNet")
    gh.point_branch(sha)
    url, created = gh.open_pr("Automation docs: update from TravelNet", _pr_body(cat, files))
    return {**result, "status": "pr_opened" if created else "pr_updated", "pr": url}
