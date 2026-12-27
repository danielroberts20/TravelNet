"""
Describe photos for Trevor on the GPU PC.
Scheduled: Sundays 10:05 UK time (pinned to the home timezone, see config/schedules.py FIXED_TIMEZONES), inside the PC's
Windows active hours so an update restart does not cut a run short. Run by hand from Prefect for "describe now"
(parameter redescribe=true re-describes photos written with an older prompt version).

Steps: wake the PC if it is off (and remember that this run woke it) -> lease -> load the model and check it is on
the GPU (restart Ollama once if not) -> describe up to PHOTO_DESC_MAX_PER_RUN photos, one row at a time so a stop
loses at most one -> train the location models that are ready (ml_location_train.py), also when there are no photos ->
end the lease -> shut the PC down only if this run woke it -> push the new descriptions to Trevor. Photos never leave
the Pi and the PC; only text goes to Trevor. Plan: plans/PHOTO_DESCRIPTIONS.md (docs).
"""

from __future__ import annotations

import base64
import io
import time
from pathlib import Path

import paramiko
from prefect import flow, get_run_logger
from config.editable import load_overrides

load_overrides()

import config.general as cfg
from compute import pc_job
from compute.pc_job import PcError, PcShell
from database.connection import get_conn
from ml.core import pc_runs, runner
from ml.photos import describe as d
from ml.photos import store, trevor_sync
from ml.photos.pc_client import OllamaOverSSH
from notifications import log_on_success, notify_on_completion, record_flow_result
from scheduled_tasks import ml_location_train

LEASE_REASON = "photo descriptions"


def image_b64(path: Path, max_px: int) -> str:
    from PIL import Image, ImageOps
    with Image.open(path) as im:
        im = ImageOps.exif_transpose(im).convert("RGB")
        im.thumbnail((max_px, max_px))
        buf = io.BytesIO()
        im.save(buf, "JPEG", quality=88)
    return base64.b64encode(buf.getvalue()).decode()


def describe_one(pc, model: str, prompt: str, img: str) -> dict:
    """One photo: the model's reply, then at most one text-only rewrite. Returns the fields to store."""
    t0 = time.monotonic()
    first = pc.chat(model, prompt, img)
    parsed = d.parse_reply(first)
    if parsed is None:
        return {"status": "error", "error": "reply was not a JSON description", "first_draft": first[:2000],
                "seconds": round(time.monotonic() - t0, 1)}
    found = d.problems(parsed)
    rewritten, final = False, parsed
    if d.needs_rewrite(found):
        second = d.parse_reply(pc.chat(model, d.rewrite_request(first, found)))
        rewritten = True
        if second is not None:
            final = second
    after = d.problems(final)
    fields = d.tidy(final)
    if found["sensitive"] or after["sensitive"]:
        fields = d.keep_summary_keywords(fields)     # a sign or document: drop keywords not in the summary
        after = d.problems(fields)
    still = after["words"] + after["codes"]
    reasons = found["words"] + found["codes"] + (["sign or document"] if found["sensitive"] else []) + \
        (["opener"] if found["opener"] else [])
    return {"status": "flagged" if still else "ok", "fields": fields, "rewritten": rewritten,
            "flagged": reasons or None, "first_draft": first[:2000] if rewritten else None, "still_flagged": still,
            "seconds": round(time.monotonic() - t0, 1)}


def check_gpu(pc, model: str, min_share: float, log) -> float:
    """Load the model, read its GPU share; restart Ollama once if it is mostly on the CPU (a boot can leave the GPU
    blocked for the container). Raises when it is still on the CPU."""
    for attempt in (1, 2):
        pc.chat(model, 'Reply with {"ok": true}')
        share = d.gpu_share(pc.ollama_ps(), model)
        log.info("Model %s GPU share: %s (attempt %d)", model, share, attempt)
        if share is not None and share >= min_share:
            return share
        if attempt == 1:
            log.warning("Model is not on the GPU; restarting %s", "ollama-server")
            pc.restart_ollama()
    raise PcError(f"{model} is still not on the GPU after an Ollama restart (share {share})")


def describe_batch(conn, pc, *, model: str, prompt_version: str, limit: int, burst_seconds: float, image_px: int,
                   photos_dir: Path, redescribe: bool, gpu_share: float, log, stop_after: float = 6 * 3600) -> dict:
    """Select, skip bursts, describe and save. Returns counts and the ids of new 'ok' rows."""
    picked = store.candidates(conn, limit, prompt_version, redescribe=redescribe)
    asked = store.queued_ids(conn)                          # photos the owner asked to have described again
    forced = [p for p in picked if p["photo_id"] in asked]
    rest = [p for p in picked if p["photo_id"] not in asked]
    keep, bursts = (d.skip_bursts(rest, burst_seconds, store.described_near(conn, rest, burst_seconds, prompt_version))
                    if burst_seconds > 0 else (rest, []))
    keep = sorted(forced + keep, key=lambda p: (p["taken_at"] or "", p["photo_id"]))
    for p in bursts:
        store.save(conn, p["photo_id"], model, prompt_version, "skipped_burst")
    counts = {"selected": len(picked), "skipped_burst": len(bursts), "ok": 0, "flagged": 0, "error": 0,
              "rewritten": 0, "seconds": 0.0}
    ok_ids, started = [], time.monotonic()
    for p in keep:
        if time.monotonic() - started > stop_after:
            log.warning("Stopping early after %.0f s; the rest waits for the next run", stop_after)
            break
        ctx = store.context(conn, p)
        try:
            img = image_b64(photos_dir / p["path"], image_px)
            r = describe_one(pc, model, d.build_prompt(ctx), img)
        except (OSError, PcError, KeyError, ValueError) as e:
            r = {"status": "error", "error": f"{type(e).__name__}: {e}"}
        store.save(conn, p["photo_id"], model, prompt_version, r["status"], fields=r.get("fields"), ctx=ctx,
                   rewritten=r.get("rewritten", False), flagged=r.get("flagged"), first_draft=r.get("first_draft"),
                   error=r.get("error"), seconds=r.get("seconds"), gpu_share=gpu_share)
        counts[r["status"]] += 1
        counts["rewritten"] += int(bool(r.get("rewritten")))
        counts["seconds"] += r.get("seconds") or 0
        if r["status"] == "ok":
            ok_ids.append(p["photo_id"])
    done = counts["ok"] + counts["flagged"] + counts["error"]
    counts["seconds_per_photo"] = round(counts.pop("seconds") / done, 1) if done else None
    return {**counts, "ok_ids": ok_ids}


# What a dropped or dead SSH connection raises. A command that ran and failed raises PcError instead.
CONNECTION_ERRORS = (paramiko.SSHException, OSError, EOFError)
RETRY_WAIT_SECONDS = 30


def _record_failure(conn, run_id: int, version: str, settings: dict, log) -> None:
    """Record a failed run in MLflow over a new connection: the run's own may be dead, or may never have opened.
    The error text stays here."""
    try:
        with PcShell() as shell:
            mlflow_run_id = pc_runs.record(shell, "photo_descriptions", version, settings, {"error": True}, log)
        store.set_mlflow_run(conn, run_id, mlflow_run_id)
    except Exception as exc:
        log.warning("MLflow did not record the failed photo run: %s", exc)


def describe_with_retry(conn, redescribe: bool, limit: int, log) -> tuple[dict, list[int]]:
    """describe(), tried once more on a new connection if the connection to the PC was lost. Photos saved before the
    drop are not described again (unless redescribe); the nightly Trevor reconcile sends their text."""
    try:
        return describe(conn, redescribe, limit, log)
    except CONNECTION_ERRORS as exc:
        log.warning("Lost the connection to the PC (%s: %s); trying once more", type(exc).__name__, exc)
        time.sleep(RETRY_WAIT_SECONDS)
        return describe(conn, redescribe, limit, log)


def describe(conn, redescribe: bool, limit: int, log) -> tuple[dict, list[int]]:
    """The photo work inside an open pc_session(): check the GPU, describe a batch, record the run here and in MLflow.
    Returns the counts and the ids to push to Trevor."""
    model, version = str(cfg.PHOTO_DESC_MODEL), d.PROMPT_VERSION
    settings = {"model": model, "limit": limit, "redescribe": redescribe}
    run_id = store.start_run(conn, version, settings)
    try:
        with OllamaOverSSH() as pc:
            share = check_gpu(pc, model, float(cfg.PHOTO_DESC_MIN_GPU_SHARE), log)
            result = describe_batch(conn, pc, model=model, prompt_version=version, limit=limit,
                                    burst_seconds=float(cfg.PHOTO_DESC_BURST_SECONDS),
                                    image_px=int(cfg.PHOTO_DESC_IMAGE_PX), photos_dir=Path(cfg.PHOTOS_DIR),
                                    redescribe=redescribe, gpu_share=share, log=log,
                                    stop_after=float(cfg.PHOTO_DESC_LEASE_HOURS) * 3600 * 0.9)
            ok_ids = result.pop("ok_ids")
            result["gpu_share"] = share
            store.finish_run(conn, run_id, "success", result)
            mlflow_run_id = pc_runs.record(pc, "photo_descriptions", version, settings, {"counts": result}, log)
            store.set_mlflow_run(conn, run_id, mlflow_run_id)
            result["mlflow_run_id"] = mlflow_run_id
            result["mlflow_runs_copied"] = pc_runs.copy_new(conn, pc, log)
    except Exception as e:
        store.finish_run(conn, run_id, "failed", {"error": f"{type(e).__name__}: {e}"[:500]})
        _record_failure(conn, run_id, version, settings, log)
        raise
    return result, ok_ids


@flow(name="Describe Photos", on_failure=[notify_on_completion], on_crashed=[notify_on_completion],
      on_completion=[log_on_success])
def describe_photos_flow(redescribe: bool = False, limit: int | None = None) -> dict:
    log = get_run_logger()
    limit = int(limit or cfg.PHOTO_DESC_MAX_PER_RUN)
    result, ok_ids, error = {"selected": 0}, [], None
    if not cfg.PHOTO_DESC_ENABLED:
        log.info("PHOTO_DESC_ENABLED is off; no photos will be described")
        result = {"enabled": False}

    with get_conn() as conn:
        photos = bool(cfg.PHOTO_DESC_ENABLED and store.candidates(conn, 1, d.PROMPT_VERSION, redescribe=redescribe))
        models = runner.due(conn=conn)
        if not photos and not models:
            log.info("No photos waiting for a description and no location model ready to train")
            record_flow_result(result)
            return result
        try:
            with pc_job.pc_session(conn, LEASE_REASON, source="photos", hours=float(cfg.PHOTO_DESC_LEASE_HOURS),
                                   wait_minutes=float(cfg.PHOTO_DESC_WAKE_WAIT_MINUTES), log=log) as session:
                # A failure in one half does not cost the other its turn on the PC; it is raised at the end.
                if photos:
                    try:
                        result, ok_ids = describe_with_retry(conn, redescribe, limit, log)
                    except Exception as e:
                        log.error("Describing photos failed: %s", e)
                        error = e
                if models:
                    try:
                        session.extend(ml_location_train.lease_hours(len(models)))
                        result["training"] = ml_location_train.train(conn, models, log)
                        ml_location_train.raise_failures(result["training"]["models"])
                    except Exception as e:
                        log.error("Training failed: %s", e)
                        error = error or e
            result["power"] = session.power
        except pc_job.PcUnavailable as e:
            if models:
                result["training"] = ml_location_train.record_miss(conn, e, log)
            if photos:
                raise

    if cfg.PHOTO_DESC_PUSH_TO_TREVOR and ok_ids:
        result["pushed_to_trevor"] = trevor_sync.push_ids(ok_ids)
    if error:
        raise error
    log.info("Describe photos: %s", result)
    record_flow_result(result)
    return result


@flow(name="Sync Photo Descriptions To Trevor", on_failure=[notify_on_completion], on_crashed=[notify_on_completion],
      on_completion=[log_on_success])
def sync_photo_descriptions_flow() -> dict:
    """Nightly full reconcile: Trevor re-indexes what a failed push missed and drops photos no longer visible."""
    log = get_run_logger()
    if not cfg.PHOTO_DESC_PUSH_TO_TREVOR:
        return {"enabled": False}
    sent = trevor_sync.reconcile_all()
    result = {"sent": sent or 0, "reconciled": sent is not None}
    log.info("Photo descriptions reconcile: %s", result)
    record_flow_result(result)
    return result
