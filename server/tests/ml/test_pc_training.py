"""Training on the GPU PC: the session, the job folder there and back, MLflow, and the flows. The PC is fake_pc.py."""
import json
import logging
import re
import sqlite3
from contextlib import contextmanager
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import numpy as np
import pandas as pd
import pytest

from compute import pc_job, power
from compute.pc_job import PcError, PcShell, PcUnavailable
from ml.core import pc_runs, pc_train, runner, store
from ml.location.pc_check.spec import SPEC as CHECK
from fake_pc import REPO, FakePc
import dummy_model

LOG = logging.getLogger("test")
NOW = datetime.now(timezone.utc)


@pytest.fixture
def db(tmp_path):
    from database.compute.power import table as compute_power
    from database.ml.correlations import table as runs
    from database.ml.model_store import table as framework
    path = tmp_path / "t.db"
    with patch("database.connection.DB_FILE", path):
        for t in (runs, framework, compute_power):
            t.init()
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    yield conn
    conn.close()


@pytest.fixture(autouse=True)
def lock(tmp_path):
    with patch.object(pc_job, "LOCK_FILE", tmp_path / "ml" / "pc_session.lock"):
        yield


@pytest.fixture
def pc(tmp_path):
    return FakePc(tmp_path / "pc")


def _train(db, pc, tmp_path, spec=CHECK):
    with PcShell(pc.connect) as shell:
        outcome = runner.run_train(conn=db, models=[spec], artefact_root=tmp_path / "models",
                                   trainer=pc_train.PcTrainer(shell, LOG))[spec.name]
        pc_runs.copy_new(db, shell, LOG)
    return outcome, db.execute("SELECT * FROM ml_runs WHERE model = ? ORDER BY id DESC", (spec.name,)).fetchone()


# ---- the job, there and back ---------------------------------------------------------------------------------

def test_a_model_trains_on_the_pc_and_predicts_here(db, pc, tmp_path):
    pytest.importorskip("skl2onnx")
    outcome, run = _train(db, pc, tmp_path)
    assert outcome == "promoted", run["notes"]
    assert (run["status"], run["compute_host"], run["serving"]) == ("success", "pc", 1)
    frames = CHECK.build(None, None)
    predicted = [r["value"] for r in CHECK.predict(run["artefact_path"], frames)]
    assert CHECK.score(predicted, frames["days"]["y"])["brier"] < 0.15
    logged = json.loads((pc.home / "runs.json").read_text())
    assert [r["run_id"] for r in logged] == [run["mlflow_run_id"]]
    assert set(logged[0]["sent"]) == {"scores", "simple_scores", "sha256", "data_hash"}      # no rows, no text
    assert db.execute("SELECT COUNT(*) FROM ml_runs").fetchone()[0] == 1                     # not copied twice
    assert pc.leftovers() == []
    ran = next(line for line in (pc.home / "docker.log").read_text().splitlines() if line.startswith("run "))
    assert "--network none" in ran and "--read-only" in ran and ":/job:ro" in ran


def test_a_failed_mlflow_write_leaves_the_job_successful(db, pc, tmp_path):
    pytest.importorskip("skl2onnx")
    (pc.home / "mlflow_fails").touch()
    outcome, run = _train(db, pc, tmp_path)
    assert outcome == "promoted" and run["status"] == "success" and run["mlflow_run_id"] is None


def test_an_onnx_file_that_disagrees_is_refused(tmp_path):
    pytest.importorskip("skl2onnx")
    from sklearn.linear_model import LinearRegression
    from ml.core import onnx
    x = np.arange(20.0).reshape(-1, 2)
    fitted = LinearRegression().fit(x, x.sum(axis=1))
    onnx.save(fitted, x, tmp_path / "good.onnx")
    assert np.allclose(onnx.predict(tmp_path / "good.onnx", x), x.sum(axis=1), atol=1e-3)
    with patch.object(onnx, "predict", return_value=x.sum(axis=1) + 0.01), pytest.raises(onnx.OnnxMismatch):
        onnx.save(fitted, x, tmp_path / "bad.onnx")


def test_a_training_error_is_recorded_without_its_message(db, pc, tmp_path):
    days = pd.date_range("2030-01-01", periods=100).strftime("%Y-%m-%d")
    spec = replace(CHECK, build=lambda conn, as_of: {"days": pd.DataFrame({"date": days, "secret": "home"})})
    outcome, run = _train(db, pc, tmp_path, spec)
    assert outcome == "failed" and run["status"] == "failed"
    assert "KeyError at" in run["notes"] and "secret" not in run["notes"] and "'y'" not in run["notes"]
    logged = json.loads((pc.home / "runs.json").read_text())[0]
    assert (logged["status"], logged["run_id"]) == ("FAILED", run["mlflow_run_id"])
    assert logged["sent"]["error"] is True
    assert not (tmp_path / "models" / spec.name / str(run["id"])).exists()


def test_a_stopped_job_fails_and_is_cleaned_up(db, pc, tmp_path):
    pc.home.joinpath("run_fails").touch()
    outcome, run = _train(db, pc, tmp_path)
    assert outcome == "failed" and "stopped" in run["notes"] and pc.leftovers() == []


def test_a_job_that_wants_the_graphics_card_gets_it_or_runs_without(pc):
    files = {"job.json": b"{}"}
    for refuses, expected in ((False, ["--gpus all"]), (True, ["--gpus all", None])):
        script = pc.home / "bin" / "docker"
        script.write_text("#!/bin/bash\necho \"$@\" >> \"$HOME/docker.log\"\n[ \"$1\" = run ] || exit 0\n"
                          + ('case "$*" in *--gpus*) exit 125 ;; esac\n' if refuses else "")
                          + 'for a in "$@"; do case "$a" in *:/job/out) echo {} > "${a%:/job/out}/result.json" ;; esac; done\n')
        (pc.home / "docker.log").unlink(missing_ok=True)
        with PcShell(pc.connect) as shell:
            assert "result.json" in pc_job.run_job(shell, "image", files, timeout_s=60, gpu=True)
        runs = [line for line in (pc.home / "docker.log").read_text().splitlines() if line.startswith("run ")]
        assert [("--gpus all" if "--gpus all" in line else None) for line in runs] == expected


def test_frames_arrive_as_they_left(tmp_path):
    import importlib.util
    entry = importlib.util.spec_from_file_location("train_entry", REPO / "pc" / "ml" / "train_entry.py")
    module = importlib.util.module_from_spec(entry)
    entry.loader.exec_module(module)
    frame = pd.DataFrame({"date": ["2030-01-01", "2030-01-02"], "country": ["NA", None], "key": ["007", "8"],
                          "x": [0.1 + 0.2, np.nan], "n": [1, 2], "flag": [True, False],
                          "at": pd.to_datetime(["2030-01-01 05:00", "2030-01-02 06:30"])})
    files = pc_train.job_files(CHECK, {"f": frame}, "hash")
    (tmp_path / "f.csv.gz").write_bytes(files["frames/f.csv.gz"])
    back = module.read_frame(tmp_path / "f.csv.gz", json.loads(files["job.json"])["frames"]["f"])
    pd.testing.assert_frame_equal(back, frame)


def test_only_pure_code_is_sent():
    sent = pc_train.code_files(CHECK)
    assert "code/ml/location/pc_check/model.py" in sent and "code/ml/location/__init__.py" in sent
    for name, text in sent.items():
        assert not re.search(r"^\s*(from|import) (database|config|notifications|compute)\b", text.decode(), re.M), name


def test_only_plain_files_in_out_are_taken():
    data = pc_job.pack({"out/a.json": b"1", "out/deep/b": b"2", "job.json": b"3", "../out/c": b"4"})
    assert pc_job.unpack(data) == {"a.json": b"1"}
    with patch.object(pc_job, "MAX_OUT_BYTES", 0), pytest.raises(PcError):
        pc_job.unpack(data)


@pytest.mark.parametrize("change", [{"sha256": "0" * 64}, {"artefact": "model.pkl"}, {"artefact": "gone.onnx"}])
def test_a_wrong_model_file_is_refused(tmp_path, change):
    import hashlib
    out = {"model.onnx": b"x", "model.pkl": b"x"}
    result = {"artefact": "model.onnx", "sha256": hashlib.sha256(b"x").hexdigest()}
    pc_train._keep_artefact(result, out, tmp_path)
    with pytest.raises(PcError):
        pc_train._keep_artefact({**result, **change}, out, tmp_path)


def test_the_last_five_model_files_and_the_serving_one_are_kept(db, tmp_path):
    def trainer(spec, frames, out_dir, data_hash):
        (out_dir / "mean.txt").write_text("1")
        score = 1.0 if not db.execute("SELECT 1 FROM ml_runs WHERE serving").fetchone() else 3.0
        return dummy_model.TrainResult({"mae": score}, {"mae": 2.0}, "mean.txt")
    spec = replace(CHECK, metric="mae")
    # a model checked against live outcomes keeps its serving run when a later training loses
    db.execute("INSERT INTO ml_predictions (model, ts_key, value, source) VALUES (?, '2030-01-01', 1, 'simple')",
               (spec.name,))
    db.commit()
    for _ in range(8):
        runner.run_train(conn=db, models=[spec], artefact_root=tmp_path, trainer=trainer)
    kept = [r[0] for r in db.execute("SELECT id FROM ml_runs WHERE artefact_path IS NOT NULL ORDER BY id")]
    assert kept == [1, 4, 5, 6, 7, 8]                       # run 1 serves
    assert sorted(int(p.name) for p in (tmp_path / spec.name).iterdir()) == kept


# ---- MLflow runs made by hand --------------------------------------------------------------------------------

def test_hand_runs_are_copied_once_without_their_settings(db, pc):
    run = {"experiment": "Default", "run_id": "r1", "name": "try 1", "start_time": 1000, "end_time": 2000,
           "status": "FINISHED", "tags": {}, "params": {"note": "private"}, "metrics": {"mae": 1.0, "simple_mae": 2.0}}
    (pc.home / "runs.json").write_text(json.dumps([run]))
    with PcShell(pc.connect) as shell:
        assert pc_runs.copy_new(db, shell, LOG) == 1
        assert pc_runs.copy_new(db, shell, LOG) == 0
    row = db.execute("SELECT * FROM ml_runs").fetchone()
    assert (row["model"], row["serving"], row["finished_at"]) == ("mlflow:Default", 0, "1970-01-01T00:00:02Z")
    assert json.loads(row["params_json"]) == {"name": "try 1"}
    assert json.loads(row["scores_json"]) == {"model": {"mae": 1.0}, "simple": {"mae": 2.0}}


# ---- the session ---------------------------------------------------------------------------------------------

@contextmanager
def _power(up=True, wakes=True):
    """The PC's state for pc_session(): already up, or off and coming up (or not) after the wake."""
    state = {"up": up}
    with patch.object(pc_job, "pc_is_up", side_effect=lambda: state["up"]), \
         patch.object(pc_job, "wait_for_ssh", return_value=wakes), patch("compute.ssh.wake_pc") as wake, \
         patch("compute.ssh.shutdown_now", return_value={"route": "wsl", "error": None}) as shut:
        yield SimpleNamespace(wake=wake, shut=shut)


def _session(db, **kw):
    return pc_job.pc_session(db, "ours", source="training", hours=1, wait_minutes=1, log=LOG, **kw)


def test_a_pc_that_was_off_is_shut_down_after_success_or_failure(db):
    with _power(up=False) as p:
        with _session(db) as session:
            assert power.latest(db)["lease_reason"] == "ours"
        assert p.wake.called and p.shut.called and session.power["shutdown"] == "wsl"
        assert power.latest(db)["lease_until"] is None and power.latest(db)["shutdown_source"] == "training"
        p.shut.reset_mock()
        with pytest.raises(ValueError), _session(db):
            raise ValueError
        assert p.shut.called


def test_a_pc_that_was_on_stays_on_and_gets_its_lease_back(db):
    until = power.set_lease(db, 10, "gaming", NOW, 168)
    with _power(up=True) as p:
        with _session(db):
            assert power.latest(db)["lease_reason"] == "ours"
        assert not p.wake.called and not p.shut.called
    row = power.latest(db)
    assert (row["lease_reason"], row["lease_until"]) == ("gaming", power.fmt(until))


def test_a_lease_set_during_the_session_is_left_alone(db):
    with _power(up=False) as p, _session(db) as session:
        power.set_lease(db, 3, "gaming", NOW, 168)
        session.extend(9)
    assert power.latest(db)["lease_reason"] == "gaming" and not p.shut.called


def test_extend_only_lengthens(db):
    with _power(), _session(db) as session:
        before = power.latest(db)["lease_until"]
        session.extend(0.5)
        assert power.latest(db)["lease_until"] == before
        session.extend(5)
        assert power.parse(power.latest(db)["lease_until"]) > NOW + timedelta(hours=4)


def test_a_pc_that_never_answers(db):
    with _power(up=False, wakes=False) as p, pytest.raises(PcUnavailable):
        with _session(db):
            pytest.fail("the body must not run")
    assert not p.shut.called                                # someone may be at it: only the guard may turn it off
    row = power.latest(db)
    assert row["shutdown_requested_at"] and row["shutdown_source"] == "training"


def test_a_slow_pc_stays_on_for_someone_elses_lease(db):
    power.set_lease(db, 10, "gaming", NOW, 168)
    with _power(up=False, wakes=False), pytest.raises(PcUnavailable), _session(db):
        pytest.fail("the body must not run")
    assert power.latest(db)["shutdown_requested_at"] is None


def test_two_sessions_do_not_overlap(db):
    with _power() as p, _session(db):
        with pytest.raises(PcUnavailable, match="Another job"), _session(db, lock_wait_hours=0):
            pytest.fail("the body must not run")
        assert power.latest(db)["lease_reason"] == "ours"
    with _power(), _session(db, lock_wait_hours=0):         # free again
        pass


def test_a_second_session_waits_for_the_first(tmp_path):
    waits = []
    first = pc_job._one_at_a_time(LOG, 1)
    first.__enter__()

    def sleep(seconds):
        waits.append(seconds)
        first.__exit__(None, None, None)
    with pc_job._one_at_a_time(LOG, 1, sleep):
        assert waits == [30]


# ---- the flows -----------------------------------------------------------------------------------------------

@contextmanager
def _flow(db, *, photos, models, session=None):
    """describe_photos_flow with fake halves. `session` replaces pc_session."""
    from scheduled_tasks import describe_photos as dp, ml_location_train as lt
    fake = MagicMock()
    fake.return_value.__enter__.return_value = SimpleNamespace(extend=lambda hours: None, power={"shutdown": None})
    fake.return_value.__exit__.return_value = False
    with patch.object(dp, "get_run_logger", return_value=LOG), patch.object(dp, "record_flow_result"), \
         patch.object(dp, "get_conn", return_value=db), patch.object(dp.store, "candidates", return_value=photos), \
         patch.object(dp.runner, "due", return_value=models), patch.object(dp.pc_job, "pc_session", session or fake) as s, \
         patch.object(dp, "describe", return_value=({"ok": 1}, [7])) as describe, \
         patch.object(lt, "train", return_value={"models": {}}) as train, \
         patch.object(dp.trevor_sync, "push_ids", return_value=1) as push, patch.object(lt, "send_notification") as alert:
        yield SimpleNamespace(run=dp.describe_photos_flow.fn, session=s, describe=describe, train=train, push=push,
                              alert=alert, dp=dp)


def test_the_pc_is_not_woken_when_nothing_is_waiting(db):
    with _flow(db, photos=[], models=[]) as f:
        assert f.run() == {"selected": 0}
        assert not f.session.called


def test_training_runs_without_photos_and_with_photos_switched_off(db):
    with _flow(db, photos=[], models=["loc_x"]) as f:
        assert f.run()["training"] == {"models": {}} and not f.describe.called
    with _flow(db, photos=[1], models=["loc_x"]) as f, patch.object(f.dp.cfg, "PHOTO_DESC_ENABLED", False):
        assert f.run()["training"] == {"models": {}} and not f.describe.called


def test_one_half_failing_does_not_stop_the_other(db):
    with _flow(db, photos=[1], models=["loc_x"]) as f:
        f.describe.side_effect = PcError("no GPU")
        with pytest.raises(PcError, match="no GPU"):
            f.run()
        assert f.train.called and not f.push.called
    with _flow(db, photos=[1], models=["loc_x"]) as f:
        f.train.side_effect = PcError("no image")
        with pytest.raises(PcError, match="no image"):
            f.run()
        assert f.push.call_args.args == ([7],)


def test_a_model_that_fails_to_train_fails_the_flow(db):
    from scheduled_tasks import ml_location_train as lt
    outcomes = {"loc_x": "failed", "loc_y": "promoted"}
    with _flow(db, photos=[1], models=["loc_x", "loc_y"]) as f:
        f.train.return_value = {"models": outcomes}
        with pytest.raises(PcError, match="Training failed for loc_x"):
            f.run()
        assert f.push.called                                # the photos were still sent
    session = MagicMock()
    session.return_value.__exit__.return_value = False
    with patch.object(lt, "get_run_logger", return_value=LOG), patch.object(lt, "get_conn", return_value=db), \
         patch.object(lt.runner, "due", return_value=list(outcomes)), patch.object(lt, "pc_session", session), \
         patch.object(lt, "train", return_value={"models": outcomes}), patch.object(lt, "record_flow_result") as recorded:
        with pytest.raises(PcError, match="loc_x"):
            lt.ml_location_train_flow.fn()
    assert recorded.called


def test_a_failed_photo_run_is_recorded_in_mlflow():
    from scheduled_tasks import describe_photos as dp
    pc = MagicMock()
    pc.return_value.__exit__.return_value = False
    with patch.object(dp, "OllamaOverSSH", pc), patch.object(dp, "PcShell"), patch.object(dp, "store") as kept, \
         patch.object(dp, "check_gpu", side_effect=PcError("private words")), \
         patch.object(dp.pc_runs, "record", return_value="r1") as record:
        with pytest.raises(PcError):
            dp.describe(None, False, 5, LOG)
    assert record.call_args.args[4] == {"error": True} and "private" not in str(record.call_args)
    assert kept.set_mlflow_run.call_args.args[2] == "r1" and kept.finish_run.call_args.args[2] == "failed"


def test_an_unreachable_pc_alerts_after_three_misses(db):
    away = MagicMock(side_effect=PcUnavailable("The PC did not answer"))
    with _flow(db, photos=[], models=["loc_x"], session=away) as f:
        assert [f.run()["training"]["in_a_row"] for _ in range(2)] == [1, 2]
        assert not f.alert.called
        f.run()
        assert f.alert.call_count == 1
    assert store.record_session(db, "success", {}) == 0
    assert store.record_session(db, "failed", {}) == 1      # a session that worked starts the count again
    with _flow(db, photos=[1], models=[], session=away) as f, pytest.raises(PcUnavailable):
        f.run()                                             # the photo job still fails at once


def test_the_check_leaves_only_its_run(db, pc, tmp_path):
    pytest.importorskip("skl2onnx")
    from scheduled_tasks import ml_location_train as lt
    with patch.object(lt, "PcShell", lambda: PcShell(pc.connect)), \
         patch.object(runner, "ARTEFACT_ROOT", tmp_path / "models"):
        out = lt.check(db, LOG)
    assert out["score_on_the_pi"]["brier"] < 0.15 and out["mlflow_run_id"]
    assert db.execute("SELECT COUNT(*) FROM ml_model_status").fetchone()[0] == 0
    assert [tuple(r) for r in db.execute("SELECT status, serving, artefact_path FROM ml_runs")] == [("success", 0, None)]
    assert not (tmp_path / "models" / CHECK.name).exists()


def test_registered_and_manual():
    from config.schedules import SCHEDULE_CONFIGS
    assert SCHEDULE_CONFIGS["ml-location-train"][0] is None
    assert '"ml-location-train":           ml_location_train_flow' in (REPO / "server/app/deployments.py").read_text()
    assert "../pc/ml:/pc-ml:ro" in (REPO / "server/docker-compose.yml").read_text()
