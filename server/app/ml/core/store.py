"""
ml/core/store.py
~~~~~~~~~~~~~~~~
The only writer of ml_model_status, ml_predictions and the location models' ml_runs rows (database/ml/model_store.py).
Callers commit.
"""
from __future__ import annotations

import json
import socket
from datetime import datetime, timedelta, timezone

from ml.core.spec import MODEL_SOURCE, SIMPLE_SOURCE, ModelSpec

STALE_RUNNING_HOURS = 24
KEEP_ARTEFACTS = 5
SESSION_MODEL = "loc_pc_session"       # ml_runs rows for the PC training sessions themselves
STATUS_COLUMNS = ("mode", "can_train", "can_show", "reason", "metric", "model_score", "simple_score",
                  "serving_run_id", "last_run_at", "last_error")
RUN_COLUMNS = ("days_used", "features_used", "params_json", "notes", "feature_version", "train_start", "train_end",
               "data_hash", "scores_json", "artefact_path", "artefact_sha256", "mlflow_run_id", "compute_host")


def now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _check(columns, allowed):
    unknown = set(columns) - set(allowed)
    if unknown:
        raise ValueError(f"Unknown columns: {sorted(unknown)}")


def set_status(conn, model: str, **fields) -> None:
    """Create or update the model's status row, changing only the fields given."""
    _check(fields, STATUS_COLUMNS)
    conn.execute("INSERT OR IGNORE INTO ml_model_status (model) VALUES (?)", (model,))
    if fields:
        sets = ", ".join(f"{c} = ?" for c in fields)
        conn.execute(f"UPDATE ml_model_status SET {sets} WHERE model = ?", (*fields.values(), model))


def start_run(conn, spec: ModelSpec, **fields) -> int:
    """Mark runs left 'running' by a crash as failed, then open a new one."""
    _check(fields, RUN_COLUMNS)
    cutoff = (datetime.now(timezone.utc) - timedelta(hours=STALE_RUNNING_HOURS)).strftime("%Y-%m-%dT%H:%M:%SZ")
    conn.execute("UPDATE ml_runs SET status = 'failed', finished_at = ?, notes = COALESCE(notes, 'abandoned') "
                 "WHERE model = ? AND status = 'running' AND started_at < ?", (now_iso(), spec.name, cutoff))
    row = {"model": spec.name, "version": str(spec.version), "status": "running",
           "compute_host": socket.gethostname(), "started_at": now_iso(), **fields}
    cur = conn.execute(f"INSERT INTO ml_runs ({', '.join(row)}) VALUES ({', '.join('?' * len(row))})", list(row.values()))
    return int(cur.lastrowid)


def finish_run(conn, run_id: int, status: str = "success", **fields) -> None:
    _check(fields, RUN_COLUMNS)
    row = {"status": status, "finished_at": now_iso(), **fields}
    conn.execute(f"UPDATE ml_runs SET {', '.join(f'{c} = ?' for c in row)} WHERE id = ?", (*row.values(), run_id))


def fail_run(conn, run_id: int, error: str, **fields) -> None:
    finish_run(conn, run_id, "failed", notes=json.dumps({"error": error[:500]}), **fields)


def record_session(conn, status: str, notes: dict) -> int:
    """One row per PC training session. Returns how many have failed in a row, this one included."""
    conn.execute("INSERT INTO ml_runs (model, version, status, compute_host, started_at, finished_at, notes) "
                 "VALUES (?, '1', ?, 'pc', ?, ?, ?)", (SESSION_MODEL, status, now_iso(), now_iso(), json.dumps(notes)))
    return conn.execute("SELECT COUNT(*) FROM ml_runs WHERE model = ? AND id > COALESCE((SELECT MAX(id) FROM ml_runs "
                        "WHERE model = ? AND status = 'success'), 0)", (SESSION_MODEL, SESSION_MODEL)).fetchone()[0]


def drop_old_artefacts(conn, model: str) -> list[str]:
    """Forget the model files beyond the newest KEEP_ARTEFACTS and the serving one. Returns the paths to delete."""
    rows = conn.execute("SELECT id, artefact_path, serving FROM ml_runs WHERE model = ? AND artefact_path IS NOT NULL "
                        "ORDER BY id DESC", (model,)).fetchall()
    old = [r for r in rows[KEEP_ARTEFACTS:] if not r["serving"]]
    conn.executemany("UPDATE ml_runs SET artefact_path = NULL WHERE id = ?", [(r["id"],) for r in old])
    return [r["artefact_path"] for r in old]


def forget(conn, model: str) -> None:
    """Remove a model's status and predictions and stop it serving. Its runs stay."""
    conn.execute("DELETE FROM ml_model_status WHERE model = ?", (model,))
    conn.execute("DELETE FROM ml_predictions WHERE model = ?", (model,))
    conn.execute("UPDATE ml_runs SET serving = 0, artefact_path = NULL WHERE model = ?", (model,))


def serving_run(conn, spec: ModelSpec):
    """The run whose artefact serves. None when there is none for this version of the model."""
    return conn.execute("SELECT id, artefact_path, artefact_sha256, scores_json FROM ml_runs WHERE model = ? "
                        "AND serving = 1 AND version = ?", (spec.name, str(spec.version))).fetchone()


def set_serving(conn, model: str, run_id: int) -> None:
    conn.execute("UPDATE ml_runs SET serving = (id = ?) WHERE model = ?", (run_id, model))


def stop_serving(conn, model: str) -> None:
    conn.execute("UPDATE ml_runs SET serving = 0 WHERE model = ? AND serving = 1", (model,))


def last_trained(conn, spec: ModelSpec):
    """The newest successful training of this version of the model, or None."""
    return conn.execute("SELECT scores_json FROM ml_runs WHERE model = ? AND version = ? AND status = 'success' "
                        "AND scores_json IS NOT NULL ORDER BY id DESC LIMIT 1",
                        (spec.name, str(spec.version))).fetchone()


def has_predictions(conn, model: str) -> bool:
    """Whether the model records predictions, so that its live score can be compared with the simple method's."""
    return conn.execute("SELECT 1 FROM ml_predictions WHERE model = ? LIMIT 1", (model,)).fetchone() is not None


def record_predictions(conn, spec: ModelSpec, run_id, rows, source: str, window=()) -> int:
    """Write the rows that have a ts_key. A prediction is written once; a model that trains nothing rewrites its own,
    and what it no longer says about the dates in `window` goes."""
    conflict = "DO NOTHING" if spec.trains else (
        "DO UPDATE SET value = excluded.value, run_id = excluded.run_id, actual = NULL, surprise = NULL "
        "WHERE value IS NOT excluded.value")
    values = [(spec.name, run_id if source == MODEL_SOURCE else None, r["ts_key"], r.get("key") or "", r.get("value"),
               source) for r in rows if "ts_key" in r]
    conn.executemany("INSERT INTO ml_predictions (model, run_id, ts_key, key, value, source) VALUES (?, ?, ?, ?, ?, ?) "
                     f"ON CONFLICT (model, ts_key, key, source) {conflict}", values)
    if not spec.trains:
        said = {(v[2], v[3]) for v in values}
        for day in window:
            old = conn.execute("SELECT id, ts_key, key FROM ml_predictions WHERE model = ? AND source = ? AND ts_key >= ? "
                               "AND ts_key < ?", (spec.name, source, day, f"{day}U")).fetchall()     # 'U' follows 'T'
            conn.executemany("DELETE FROM ml_predictions WHERE id = ?", [(r[0],) for r in old if (r[1], r[2]) not in said])
    return len(values)


def fill_actuals(conn, spec: ModelSpec) -> int:
    pending = conn.execute("SELECT id, ts_key, key, value, source FROM ml_predictions WHERE model = ? "
                           "AND actual IS NULL", (spec.name,)).fetchall()
    if not pending:
        return 0
    found = spec.actuals(conn, pending)
    conn.executemany("UPDATE ml_predictions SET actual = ?, surprise = ? WHERE id = ?",
                     [(actual, surprise, i) for i, (actual, surprise) in found.items()])
    return len(found)


def scored_pairs(conn, model: str, version: int) -> list[tuple]:
    """(date, model value, simple value, actual) where both sources predicted and the outcome is known.

    Weekly refits of one version count together: they are the same method, and one refit rarely serves for the 14 dates
    the fallback needs. Another version does not count, nor does a date the predicting run had been trained on."""
    return [tuple(r) for r in conn.execute(
        "SELECT substr(m.ts_key, 1, 10), m.value, s.value, m.actual FROM ml_predictions m "
        "JOIN ml_predictions s ON s.model = m.model AND s.ts_key = m.ts_key AND s.key = m.key AND s.source = ? "
        "JOIN ml_runs r ON r.id = m.run_id AND r.version = ? "
        "WHERE m.model = ? AND m.source = ? AND m.actual IS NOT NULL "
        "AND (r.train_end IS NULL OR substr(m.ts_key, 1, 10) > r.train_end) ORDER BY m.ts_key, m.key",
        (SIMPLE_SOURCE, str(version), model, MODEL_SOURCE))]
