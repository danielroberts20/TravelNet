"""
ml/core/runner.py
~~~~~~~~~~~~~~~~~
Runs the location models: run_daily() predicts, fills in outcomes and applies the fallback; run_train() trains and
promotes. No model writes its own flow or run bookkeeping, and one model failing does not stop the others.

Training runs in this process unless run_train() is given a trainer: ml/core/pc_train.py runs it on the GPU PC.
"""
from __future__ import annotations

import hashlib
import json
import logging
import shutil
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

import config.general  # registers the models' LOC_*_MODE settings  # noqa: F401
from config.editable import get_value, load_overrides
from config.general import DATA_DIR
from database.connection import get_conn
from ml.core import evaluate, registry, store
from ml.core.spec import MODEL_SOURCE, OFF, SHADOW, SIMPLE_SOURCE, ModelSpec

logger = logging.getLogger(__name__)
ARTEFACT_ROOT = DATA_DIR / "ml" / "models"
FALLBACK_REASON = f"The simple method is serving: the model was worse over the last {evaluate.FALLBACK_DAYS} days."
ERROR_REASON = "The simple method is serving: the model failed to predict."
LOST_REASON = "The simple method is serving: the last training did not beat it."
FAILED = "failed"                                          # nothing was served
MODEL_FAILED = "simple, the model failed"


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _data_hash(frames: dict) -> str:
    h = hashlib.sha256()
    for name in sorted(frames):
        f = frames[name]
        h.update(f"{name}:{','.join(map(str, f.columns))}".encode())
        h.update(pd.util.hash_pandas_object(f, index=False).values.tobytes())
    return h.hexdigest()


def _frame_facts(frames: dict) -> dict:
    """The training window and feature version recorded with a run."""
    dated = [f for n, f in frames.items() if n != "today" and not n.startswith("static_") and len(f)]
    versions = [int(f["feature_version"].max()) for f in dated if "feature_version" in f]
    return {"train_start": min((str(f["date"].min()) for f in dated), default=None),
            "train_end": max((str(f["date"].max()) for f in dated), default=None),
            "feature_version": max(versions, default=None),
            "data_hash": _data_hash(frames)}


def _gate(conn, spec: ModelSpec):
    """Record the model's mode and gate. Returns the gate, or None when the model is switched off."""
    mode = get_value(spec.mode_setting, SHADOW)
    if mode == OFF:
        store.set_status(conn, spec.name, mode=mode, last_error=None)
        return None
    gate = spec.gate(conn)
    store.set_status(conn, spec.name, mode=mode, can_train=int(gate.can_train), can_show=int(gate.can_show),
                     reason=gate.reason, metric=spec.metric)
    return gate


def _model_rows(conn, spec: ModelSpec, frames: dict, serving):
    """(run id, the model's rows, error). A model that fails gives no rows and its error, so the simple method serves."""
    run_id = None
    try:
        if not spec.trains:
            run_id = store.start_run(conn, spec, **_frame_facts(frames))
            return run_id, spec.predict(None, frames), None
        if serving is None:
            return None, None, None
        artefact = Path(serving["artefact_path"]) if serving["artefact_path"] else None
        if artefact is not None and _sha256(artefact) != serving["artefact_sha256"]:
            raise RuntimeError(f"Artefact of run {serving['id']} does not match its checksum")
        return serving["id"], spec.predict(artefact, frames), None
    except Exception as exc:
        logger.exception("Location model %s could not predict; the simple method serves", spec.name)
        error = _error(exc)
        if run_id is not None:
            store.fail_run(conn, run_id, error)
        return None, None, error


def _error(exc: Exception) -> str:
    return f"{type(exc).__name__}: {exc}"[:500]


def _daily(conn, spec: ModelSpec, as_of: datetime) -> str:
    gate = _gate(conn, spec)
    if gate is None:
        return "off"
    if not (gate.can_train or gate.can_show):
        return "waiting"
    frames = spec.build(conn, as_of)
    serving = store.serving_run(conn, spec) if spec.trains else None
    simple_rows = spec.simple(frames)                       # first: it must not depend on the model working
    run_id, model_rows, error = _model_rows(conn, spec, frames, serving)
    window = [str(d) for d in frames["window"]["date"]] if "window" in frames else ()
    store.record_predictions(conn, spec, run_id, simple_rows, SIMPLE_SOURCE, window)
    if model_rows is not None:
        store.record_predictions(conn, spec, run_id, model_rows, MODEL_SOURCE, window)
    store.fill_actuals(conn, spec)

    use_simple, model_score, simple_score = evaluate.fallback(
        store.scored_pairs(conn, spec.name, spec.version), spec.score, spec.metric, spec.higher_is_better)
    lost = None                                             # the training that took an unchecked model out of service
    if spec.trains and serving is None and not store.has_predictions(conn, spec.name):
        lost = store.last_trained(conn, spec)
    shown = serving or lost
    if model_score is None and shown is not None:          # nothing scored live yet: show the training scores
        scores = json.loads(shown["scores_json"])
        model_score, simple_score = scores["model"].get(spec.metric), scores["simple"].get(spec.metric)
    by_model = model_rows is not None and (spec.discovers or not use_simple)
    spec.store(conn, run_id if by_model else None, model_rows if by_model else simple_rows)
    if not spec.trains and error is None:
        store.finish_run(conn, run_id)
    reason = (ERROR_REASON if error else LOST_REASON if lost is not None
              else FALLBACK_REASON if use_simple and model_rows is not None and not spec.discovers else gate.reason)
    store.set_status(conn, spec.name, reason=reason, model_score=model_score, simple_score=simple_score,
                     serving_run_id=run_id if by_model else None, last_run_at=store.now_iso(), last_error=error)
    return MODEL_FAILED if error else "model" if by_model else "simple"


def _train_here(spec: ModelSpec, frames: dict, out_dir: Path, data_hash: str):
    return spec.train(frames, out_dir)


def _train(conn, spec: ModelSpec, as_of: datetime, root: Path, trainer) -> str:
    gate = _gate(conn, spec)
    if gate is None:
        return "off"
    if not spec.trains:
        return "nothing to train"
    if not gate.can_train:
        return "waiting"
    frames = spec.build(conn, as_of)
    facts = _frame_facts(frames)
    host = getattr(trainer, "host", None)
    run_id = store.start_run(conn, spec, **facts, **({"compute_host": host} if host else {}))
    conn.commit()                                          # a crash leaves a 'running' row to be marked failed
    out_dir = root / spec.name / str(run_id)
    try:
        out_dir.mkdir(parents=True, exist_ok=True)
        result = trainer(spec, frames, out_dir, facts["data_hash"])
        artefact = out_dir / result.artefact if result.artefact else None
        promote, why = evaluate.should_promote(spec.metric, spec.higher_is_better, result.scores, result.simple_scores)
        store.finish_run(
            conn, run_id, days_used=result.days_used, features_used=result.features_used,
            params_json=json.dumps(result.params, sort_keys=True),
            scores_json=json.dumps({"model": result.scores, "simple": result.simple_scores}, sort_keys=True),
            artefact_path=str(artefact) if artefact else None,
            artefact_sha256=_sha256(artefact) if artefact else None,
            mlflow_run_id=result.mlflow_run_id, notes=why)
    except Exception as exc:
        conn.rollback()
        store.fail_run(conn, run_id, str(exc), mlflow_run_id=getattr(exc, "mlflow_run_id", None))
        conn.commit()
        shutil.rmtree(out_dir, ignore_errors=True)
        raise
    if promote or spec.discovers:
        store.set_serving(conn, spec.name, run_id)
        store.set_status(conn, spec.name, serving_run_id=run_id, model_score=result.scores.get(spec.metric),
                         simple_score=result.simple_scores.get(spec.metric))
    elif not store.has_predictions(conn, spec.name):
        # Nothing this model says is scored later, so the fallback could never overrule an older run: the newest
        # training decides.
        store.stop_serving(conn, spec.name)
        store.set_status(conn, spec.name, serving_run_id=None, reason=LOST_REASON,
                         model_score=result.scores.get(spec.metric), simple_score=result.simple_scores.get(spec.metric))
    store.set_status(conn, spec.name, last_run_at=store.now_iso(), last_error=None)
    old = store.drop_old_artefacts(conn, spec.name)
    conn.commit()
    for path in old:
        shutil.rmtree(Path(path).parent, ignore_errors=True)
    return "promoted" if promote else "not promoted"


def _each(names, conn, models, step) -> dict:
    load_overrides()                                       # modes are set from the Dashboard
    specs = registry.select(names, models)
    own = conn is None
    conn = get_conn() if own else conn
    outcomes = {}
    try:
        for spec in specs:
            try:
                outcomes[spec.name] = step(conn, spec)
                conn.commit()
            except Exception as exc:
                conn.rollback()
                logger.exception("Location model %s failed", spec.name)
                store.set_status(conn, spec.name, last_run_at=store.now_iso(),
                                 last_error=_error(exc))
                conn.commit()
                outcomes[spec.name] = FAILED
    finally:
        if own:
            conn.close()
    return outcomes


def failures(outcomes: dict) -> list[str]:
    """The models in run_daily()'s or run_train()'s outcomes that raised, the simple method serving or not."""
    return sorted(name for name, outcome in outcomes.items() if outcome in (FAILED, MODEL_FAILED))


def run_daily(names=None, *, conn=None, as_of: datetime | None = None, models=None) -> dict:
    """Predict with each model. Returns {name: 'model' | 'simple' | MODEL_FAILED | 'waiting' | 'off' | 'failed'}."""
    as_of = as_of or datetime.now(timezone.utc)
    return _each(names, conn, models, lambda c, s: _daily(c, s, as_of))


def due(names=None, *, conn=None, models=None) -> list[str]:
    """The models run_train() would train now, so the PC is not woken for nothing."""
    def check(c, spec):
        gate = _gate(c, spec) if spec.trains else None
        return gate is not None and gate.can_train
    return [name for name, ready in _each(names, conn, models, check).items() if ready is True]


def run_train(names=None, *, conn=None, as_of: datetime | None = None, models=None,
              artefact_root: Path | None = None, trainer=_train_here) -> dict:
    """Train each model that can, with trainer(spec, frames, out_dir, data_hash) -> TrainResult. Returns {name: 'promoted' | 'not promoted' | 'waiting' | ... | 'failed'}."""
    as_of = as_of or datetime.now(timezone.utc)
    root = artefact_root or ARTEFACT_ROOT
    return _each(names, conn, models, lambda c, s: _train(c, s, as_of, root, trainer))
