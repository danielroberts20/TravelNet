"""
public/github_publish.py
~~~~~~~~~~~~~~~~~~~~~~~~
Commit one JSON file to the public TravelNet repo through the GitHub contents API (GitHub Pages then serves it
from the repo's docs/ folder). Used by build-public-explorer. Same token and repo as push-public-stats.
"""
from __future__ import annotations

import base64
import json
from datetime import datetime, timezone

import requests

from config.settings import settings

GITHUB_API = "https://api.github.com"
BRANCH = "main"


def _headers() -> dict:
    return {
        "Authorization": f"Bearer {settings.github_public_stats_token}",
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
    }


def publish_json(path: str, payload: dict, label: str) -> str:
    """Create or update `path` with `payload` (pretty JSON). Returns "Created <path>" or "Updated <path>"."""
    url = f"{GITHUB_API}/repos/{settings.github_repo}/contents/{path}"
    headers = _headers()
    resp = requests.get(url, headers=headers, timeout=10, params={"ref": BRANCH})
    if resp.status_code == 200:
        sha = resp.json().get("sha")
    elif resp.status_code == 404:
        sha = None
    else:
        resp.raise_for_status()
        sha = None
    content = json.dumps(payload, indent=2, ensure_ascii=False)
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    body = {"message": f"chore: update {label} [{now}]",
            "content": base64.b64encode(content.encode()).decode(), "branch": BRANCH}
    if sha:
        body["sha"] = sha
    put = requests.put(url, headers=headers, json=body, timeout=15)
    put.raise_for_status()
    return f"{'Updated' if sha else 'Created'} {path}"
