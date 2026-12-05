"""
docs_index/split.py
~~~~~~~~~~~~~~~~~~~
Split staged PUBLIC documentation pages (the output of the docs repo's `tools/prepare.py public`) into sections for
Trevor's search_docs index. Pure functions, no I/O. Plan: plans/SEARCH_DOCS.md in the docs.

One section per H2/H3 heading (text before the first H2 belongs to the page's intro). Each section is titled
"Page title > Heading", links to the page on the public site with the heading's anchor, and carries the page's
last_verified. Mermaid diagrams, HTML comments and raw HTML lines (banners) are dropped. Long sections are split into
overlapping windows; tiny ones are merged into the section before.
"""

from __future__ import annotations

import re
import unicodedata
from typing import Optional

import yaml

SERVICES = ("travelnet", "dashboard", "trevor", "watchdog", "platform")
HEADING = re.compile(r"^(#{1,3})\s+(.+?)\s*#*\s*$")
FENCE = re.compile(r"^\s*(```|~~~)")


def slugify(text: str, used: Optional[dict] = None) -> str:
    """Python-Markdown's toc slug (what the site uses for anchors): lowercase, drop punctuation (underscores stay),
    spaces to hyphens; repeats on one page get _1, _2. Checked against the built public site on 2026-12-05."""
    value = unicodedata.normalize("NFKD", re.sub(r"`|\*", "", text)).encode("ascii", "ignore").decode()
    value = re.sub(r"[^\w\s-]", "", value).strip().lower()
    slug = re.sub(r"[-\s]+", "-", value)
    if used is not None:
        base, n = slug, used.get(slug, 0)
        if n:
            slug = f"{base}_{n}"
        used[base] = n + 1
    return slug


def front_matter(raw: str) -> tuple[dict, str]:
    if raw.startswith("---"):
        end = raw.find("\n---", 3)
        if end != -1:
            meta = yaml.safe_load(raw[3:end]) or {}
            return (meta if isinstance(meta, dict) else {}), raw[end + 4:].lstrip("\n")
    return {}, raw


def clean(body: str) -> str:
    """Drop Mermaid and other fenced diagrams' noise, HTML comments and raw HTML lines; keep Markdown text and tables."""
    body = re.sub(r"<!--.*?-->", "", body, flags=re.S)
    out, fence, mermaid = [], False, False
    for line in body.splitlines():
        if FENCE.match(line):
            if not fence:
                fence, mermaid = True, "mermaid" in line
                if not mermaid:
                    out.append(line)
            else:
                if not mermaid:
                    out.append(line)
                fence, mermaid = False, False
            continue
        if fence:
            if not mermaid:
                out.append(line)
            continue
        if re.match(r"^\s*<[a-zA-Z/][^>]*>", line):        # raw HTML (demo banners and similar)
            continue
        out.append(line)
    return re.sub(r"\n{3,}", "\n\n", "\n".join(out)).strip()


def page_url(rel_path: str, site_url: str) -> str:
    """docs/travelnet/reference/jobs.md -> <site>/travelnet/reference/jobs/ (the site uses directory URLs)."""
    p = rel_path[:-3] if rel_path.endswith(".md") else rel_path
    if p == "index" or p.endswith("/index") or p.endswith("/README") or p == "README":
        p = p.rsplit("/", 1)[0] if "/" in p else ""
    return site_url.rstrip("/") + "/" + (p + "/" if p else "")


def service_of(rel_path: str) -> str:
    top = rel_path.split("/", 1)[0]
    return top if top in SERVICES else "platform"


def _windows(words: list[str], size: int, overlap: int) -> list[str]:
    if len(words) <= size:
        return [" ".join(words)]
    out, start = [], 0
    while start < len(words):
        out.append(" ".join(words[start:start + size]))
        if start + size >= len(words):
            break
        start += size - overlap
    return out


def split_page(rel_path: str, raw: str, site_url: str, *, max_words: int = 1200, overlap: int = 100,
               min_words: int = 40) -> list[dict]:
    """Sections of one staged page: [{id, page, title, url, service, last_verified, text}]."""
    meta, body = front_matter(raw)
    body = clean(body)
    url = page_url(rel_path, site_url)
    page_id = rel_path[:-3] if rel_path.endswith(".md") else rel_path
    title = str(meta.get("title") or "").strip()
    used: dict = {}
    parts: list[list] = [[None, None, []]]                 # [heading, slug, lines]
    for line in body.splitlines():
        m = HEADING.match(line)
        if m and len(m.group(1)) == 1:
            title = title or m.group(2).strip()
            slugify(m.group(2), used)                      # the H1 takes its slug too
            continue
        if m:
            heading = m.group(2).strip()
            parts.append([heading, slugify(heading, used), []])
            continue
        parts[-1][2].append(line)

    merged: list[list] = []
    for heading, slug, lines in parts:
        text = "\n".join(lines).strip()
        if not text and heading is None:
            continue
        if merged and len(text.split()) < min_words:
            prev = merged[-1]
            prev[2] = (prev[2] + "\n\n" + (f"{heading}: " if heading else "") + text).strip()
            continue
        merged.append([heading, slug, text])

    sections = []
    for heading, slug, text in merged:
        if not text:
            continue
        name = f"{title} > {heading}" if heading else title or page_id
        chunks = _windows(text.split(" "), max_words, overlap) if len(text.split()) > max_words else [text]
        for i, chunk in enumerate(chunks):
            sid = f"{page_id}#{slug or 'intro'}" + (f"~{i + 1}" if len(chunks) > 1 else "")
            sections.append({"id": sid, "page": rel_path, "title": name + (f" ({i + 1}/{len(chunks)})" if len(chunks) > 1 else ""),
                             "url": url + (f"#{slug}" if slug else ""), "service": service_of(rel_path),
                             "last_verified": str(meta.get("last_verified") or "")[:200] or None, "text": chunk})
    return sections
