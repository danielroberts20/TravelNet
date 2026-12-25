"""
ml/photos/store.py
~~~~~~~~~~~~~~~~~~
Database side of photo descriptions: which photos to describe, the location context for each, writing the rows, and
the visible set sent to Trevor. Always selects through photos_visible, so a hidden or deleted photo is never described
or sent.
"""

from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timedelta, timezone
from typing import Optional

from ml.photos.describe import place_name

RUN_MODEL = "photo-descriptions"


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def candidates(conn: sqlite3.Connection, limit: int, prompt_version: str, redescribe: bool = False) -> list[dict]:
    """Visible, stored still photos with no description yet, oldest first. When redescribing: photos with no result
    for this prompt version, and also its earlier burst skips (re-checked, since the neighbours are re-described too).
    Screenshots, screen recordings and videos are never described."""
    conn.row_factory = sqlite3.Row
    have = ("SELECT 1 FROM photo_descriptions d WHERE d.photo_id = v.photo_id"
            + (" AND d.prompt_version = ? AND d.status != 'skipped_burst'" if redescribe else ""))
    queued = "v.photo_id IN (SELECT photo_id FROM photo_redescribe_queue)"
    for with_queue in (True, False):         # an older database has no queue table: select without it
        try:
            rows = conn.execute(f"""
                SELECT v.photo_id, v.taken_at, v.local_date, v.latitude, v.longitude, v.place_id, f.path
                FROM photos_visible v JOIN photo_files f ON f.photo_id = v.photo_id
                WHERE f.path IS NOT NULL
                  AND COALESCE(v.is_screenshot, 0) = 0 AND COALESCE(v.is_screen_recording, 0) = 0
                  AND COALESCE(v.media_type, 'photo') = 'photo'
                  AND (NOT EXISTS ({have}){' OR ' + queued if with_queue else ''})
                ORDER BY v.taken_at, v.photo_id
                LIMIT ?""", ((prompt_version, limit) if redescribe else (limit,))).fetchall()
            return [dict(r) for r in rows]
        except sqlite3.OperationalError:
            if not with_queue:
                raise
    return []


def queued_ids(conn: sqlite3.Connection) -> set[int]:
    """Photos the owner asked to be described again (they are exempt from burst skipping, which would otherwise
    replace a good description with a skip)."""
    try:
        return {r[0] for r in conn.execute("SELECT photo_id FROM photo_redescribe_queue")}
    except sqlite3.OperationalError:
        return set()


def described_near(conn: sqlite3.Connection, photos: list[dict], seconds: float, prompt_version: str) -> list[dict]:
    """Photos already described with THIS prompt version within `seconds` of the batch's time span (for the burst
    rule). Only the same version counts: when redescribing, an older version's row says nothing about whether the
    photo is a burst shot in this run (on 2026-12-05 it made two described photos count as bursts)."""
    times = sorted(p["taken_at"] for p in photos if p.get("taken_at"))
    if not times:
        return []
    lo = _shift(times[0], -seconds); hi = _shift(times[-1], seconds)
    conn.row_factory = sqlite3.Row
    rows = conn.execute("""
        SELECT pm.id AS photo_id, pm.taken_at, pm.place_id FROM photo_metadata pm
        WHERE pm.taken_at BETWEEN ? AND ?
          AND EXISTS (SELECT 1 FROM photo_descriptions d WHERE d.photo_id = pm.id AND d.status = 'ok'
                      AND d.prompt_version = ?)
    """, (lo, hi, prompt_version)).fetchall()
    return [dict(r) for r in rows]


def _shift(ts: str, seconds: float) -> str:
    try:
        dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
    except ValueError:
        return ts
    return (dt + timedelta(seconds=seconds)).strftime("%Y-%m-%dT%H:%M:%S") + ts[19:]


def context(conn: sqlite3.Connection, photo: dict) -> dict:
    """Coordinates, geocoded place and the owner's label for one photo (the prompt's location line)."""
    conn.row_factory = sqlite3.Row
    ctx = {"lat": photo.get("latitude"), "lon": photo.get("longitude"), "place": None, "label": None}
    if photo.get("place_id") is not None:
        pl = conn.execute("SELECT suburb, city, locality, region, country FROM places WHERE id = ?",
                          (photo["place_id"],)).fetchone()
        if pl:
            ctx["place"] = place_name(dict(pl))
        k = conn.execute("SELECT label FROM known_places WHERE place_id = ? AND deleted_at IS NULL AND label IS NOT NULL "
                         "ORDER BY id LIMIT 1", (photo["place_id"],)).fetchone()
        if k:
            ctx["label"] = k["label"]
    return ctx


def save(conn: sqlite3.Connection, photo_id: int, model: str, prompt_version: str, status: str, *,
         fields: Optional[dict] = None, ctx: Optional[dict] = None, rewritten: bool = False,
         flagged: Optional[list] = None, first_draft: Optional[str] = None, error: Optional[str] = None,
         seconds: Optional[float] = None, gpu_share: Optional[float] = None) -> None:
    """Write one result as the photo's current row (an earlier row for another version stays, not current)."""
    f = fields or {}
    conn.execute("UPDATE photo_descriptions SET is_current = 0 WHERE photo_id = ?", (photo_id,))
    conn.execute("""
        INSERT INTO photo_descriptions (photo_id, model, prompt_version, status, summary, place_type, group_size,
            occasion, keywords_json, context_json, rewritten, flagged_json, first_draft, error, seconds, gpu_share,
            is_current)
        VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,1)
        ON CONFLICT (photo_id, model, prompt_version) DO UPDATE SET
            status = excluded.status, summary = excluded.summary, place_type = excluded.place_type,
            group_size = excluded.group_size, occasion = excluded.occasion, keywords_json = excluded.keywords_json,
            context_json = excluded.context_json, rewritten = excluded.rewritten, flagged_json = excluded.flagged_json,
            first_draft = excluded.first_draft, error = excluded.error, seconds = excluded.seconds,
            gpu_share = excluded.gpu_share, is_current = 1, created_at = strftime('%Y-%m-%dT%H:%M:%SZ', 'now')
    """, (photo_id, model, prompt_version, status, f.get("summary"), f.get("place_type"), f.get("group"),
          f.get("occasion"), json.dumps(f["keywords"]) if f.get("keywords") is not None else None,
          json.dumps(ctx, sort_keys=True) if ctx else None, int(bool(rewritten)),
          json.dumps(flagged) if flagged else None, first_draft, (error or None) and error[:500], seconds, gpu_share))
    try:
        conn.execute("DELETE FROM photo_redescribe_queue WHERE photo_id = ?", (photo_id,))     # the request is answered
    except sqlite3.OperationalError:
        pass
    conn.commit()


def for_trevor(conn: sqlite3.Connection, photo_ids: Optional[list[int]] = None) -> list[dict]:
    """The descriptions Trevor may index: read through photos_visible, so only visible photos with an 'ok' row."""
    conn.row_factory = sqlite3.Row
    where, args = "v.description IS NOT NULL", []
    if photo_ids is not None:
        if not photo_ids:
            return []
        where += f" AND v.photo_id IN ({','.join('?' * len(photo_ids))})"
        args = list(photo_ids)
    rows = conn.execute(f"""
        SELECT v.photo_id, v.taken_at, v.local_date, v.description, v.description_place_type, v.description_group,
               v.description_occasion, v.description_keywords, pl.city, pl.locality, pl.country,
               d.model, d.prompt_version
        FROM photos_visible v
        LEFT JOIN places pl ON pl.id = v.place_id
        LEFT JOIN photo_descriptions d ON d.photo_id = v.photo_id AND d.is_current = 1
        WHERE {where} ORDER BY v.taken_at""", args).fetchall()
    out = []
    for r in rows:
        local_date = r["local_date"] or (r["taken_at"] or "")[:10]
        if not local_date:
            continue
        out.append({"photo_id": r["photo_id"], "local_date": local_date, "taken_at": r["taken_at"],
                    "summary": r["description"], "place_type": r["description_place_type"],
                    "group": r["description_group"], "occasion": r["description_occasion"],
                    "keywords": json.loads(r["description_keywords"] or "[]"),
                    "town": r["city"] or r["locality"], "country": r["country"],
                    "model": r["model"], "prompt_version": r["prompt_version"]})
    return out


def start_run(conn: sqlite3.Connection, version: str, params: dict) -> int:
    cur = conn.execute("INSERT INTO ml_runs (model, version, status, compute_host, started_at, params_json) "
                       "VALUES (?, ?, 'running', 'pc', ?, ?)", (RUN_MODEL, version, _now(), json.dumps(params, sort_keys=True)))
    conn.commit()
    return int(cur.lastrowid)


def finish_run(conn: sqlite3.Connection, run_id: int, status: str, notes: dict) -> None:
    conn.execute("UPDATE ml_runs SET status = ?, finished_at = ?, notes = ? WHERE id = ?",
                 (status, _now(), json.dumps(notes, sort_keys=True), run_id))
    conn.commit()


def set_mlflow_run(conn: sqlite3.Connection, run_id: int, mlflow_run_id: Optional[str]) -> None:
    conn.execute("UPDATE ml_runs SET mlflow_run_id = ? WHERE id = ?", (mlflow_run_id, run_id))
    conn.commit()
