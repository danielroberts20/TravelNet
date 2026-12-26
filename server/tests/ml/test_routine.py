"""The routine model and its unusual-day cards, on invented days only."""
import json
import sqlite3
from datetime import date, datetime, timedelta, timezone
from unittest.mock import patch

import numpy as np
import pandas as pd
import pytest

from database.review import ml_surprise_day as cards
from database.review import service
from ml.core import runner, store
from ml.location.routine import data, model
from ml.location.routine.spec import SPEC

START = date(2030, 1, 1)


def day(n: int) -> str:
    return (START + timedelta(days=n)).isoformat()


def noon(n: int) -> datetime:
    d = START + timedelta(days=n)
    return datetime(d.year, d.month, d.day, 12, tzinfo=timezone.utc)


def pattern(n: int, hour: int) -> int:
    """Out from 9 to 5 on weekdays."""
    return int((START + timedelta(days=n)).weekday() < 5 and 9 <= hour < 17)


def frames(n_days: int, away=pattern, phase="settled", nights=30) -> dict:
    hours = [(day(n), h, float(away(n, h))) for n in range(n_days) for h in model.WAKING]
    days = [(day(n), nights, phase) for n in range(n_days)]
    return {"hours": pd.DataFrame(hours, columns=["date", "hour", "away"]),
            "days": pd.DataFrame(days, columns=["date", "nights_at_base", "phase"]),
            "today": pd.DataFrame({"date": [day(n_days)]})}


def test_features_never_see_the_day_being_predicted():
    f = frames(40)
    before = model.features(f["hours"], f["days"], [day(30)])
    changed = frames(40, away=lambda n, h: 1 - pattern(n, h) if n >= 30 else pattern(n, h),
                     phase="moving")
    changed["days"].loc[changed["days"]["date"] < day(30), "phase"] = "settled"
    after = model.features(changed["hours"], changed["days"], [day(30)])
    pd.testing.assert_frame_equal(before.drop(columns="away"), after.drop(columns="away"))


def test_the_simple_rule_is_smoothed():
    table = model.features(frames(20)["hours"], frames(20)["days"], [day(20)])
    chance = table.set_index("hour")["simple"]
    assert chance[7] == pytest.approx(0.5 / 15)                      # never away, but not 0%
    assert chance[12] == pytest.approx((10 + 0.5) / 15)
    assert model.features(frames(0)["hours"], frames(0)["days"], [day(0)])["simple"].eq(0.5).all()


@pytest.mark.parametrize("phase,nights,fallback", [("settled", 14, False), ("settled", 13, True),
                                                   ("moving", 30, True), ("transit", 30, True)])
def test_the_simple_rule_serves_while_moving_and_at_a_new_base(phase, nights, fallback):
    f = frames(20, phase=phase, nights=nights)
    assert model.features(f["hours"], f["days"], [day(20)])["fallback"].eq(fallback).all()


def test_predict_uses_the_simple_rule_where_it_must(tmp_path):
    f = frames(20, phase="moving")
    with patch("ml.core.onnx.predict", return_value=np.tile([0.0, 1.0], (len(model.WAKING), 1))):
        rows = model.predict(tmp_path / "model.onnx", f)
    assert [r["value"] for r in rows] == [r["value"] for r in model.simple(f) if "value" in r]


def test_train_and_onnx_parity(tmp_path):
    pytest.importorskip("skl2onnx")
    pytest.importorskip("onnxruntime")
    f = frames(120)
    result = model.train(f, tmp_path)                                # onnx.save fails if the file disagrees
    assert result.scores["log_loss"] < result.simple_scores["log_loss"]
    rows = model.predict(tmp_path / "model.onnx", f)
    assert len(rows) == len(model.WAKING) and all(0 < r["value"] < 1 for r in rows)


@pytest.fixture
def db(tmp_path):
    from database.location.overland.table import table as overland
    from database.ml.correlations import table as runs
    from database.ml.features import table as features
    from database.ml.model_store import table as framework
    from database.review.actions import table as actions
    from database.review.queue import table as queue
    from database.transition.timezone.table import table as zones
    path = tmp_path / "t.db"
    with patch("database.connection.DB_FILE", path):
        for t in (runs, framework, overland, zones, features, queue, actions):
            t.init()
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    yield conn
    conn.close()


def add_day(conn, n: int, away=pattern, unknown=(), nights=30):
    conn.execute("INSERT INTO ml_day_facts (date, base_lat, base_lon, nights_at_base, was_in_transit, feature_version) "
                 "VALUES (?, 10.0, -150.0, ?, 0, 1)", (day(n), nights))
    for h in model.WAKING:
        state = "unknown" if h in unknown else "other" if away(n, h) else "base"
        conn.execute("INSERT INTO ml_hour_facts (hour_utc, local_date, local_hour, tz, state, coverage, feature_version)"
                     " VALUES (?, ?, ?, 'UTC', ?, 1, 1)", (f"{day(n)}T{h:02d}:00:00Z", day(n), h, state))
    conn.commit()


def run(conn, n: int):
    """The daily run on day n: every earlier day is built."""
    return runner.run_daily(conn=conn, as_of=noon(n), models=[SPEC])[SPEC.name]


def day_row(conn, n: int):
    return conn.execute("SELECT actual, surprise FROM ml_predictions WHERE key = 'day' AND ts_key = ?",
                        (day(n),)).fetchone()


def test_outcomes_and_day_surprise_are_filled_once_the_day_is_built(db):
    for n in range(20):
        add_day(db, n)
    assert run(db, 20) == "simple"
    assert db.execute("SELECT COUNT(*) FROM ml_predictions WHERE actual IS NOT NULL").fetchone()[0] == 0
    add_day(db, 20)
    run(db, 21)
    hours = db.execute("SELECT actual, surprise FROM ml_predictions WHERE key = '' AND ts_key LIKE ?",
                       (f"{day(20)}%",)).fetchall()
    assert len(hours) == 16 and all(r["actual"] is not None for r in hours)
    row = day_row(db, 20)
    assert row["actual"] == pytest.approx(np.mean([r["surprise"] for r in hours]))
    assert row["surprise"] is None                                   # nothing to rank it against yet


def test_a_day_with_gaps_waits_then_scores_on_what_is_known(db):
    for n in range(20):
        add_day(db, n)
    run(db, 20)
    add_day(db, 20, unknown=(7, 8))
    run(db, 21)
    assert day_row(db, 20)["actual"] is None
    add_day(db, 21)
    add_day(db, 22)
    run(db, 23)
    assert day_row(db, 20)["actual"] is not None


def scored(conn, n: int, surprise: float, rank=None):
    conn.execute("INSERT INTO ml_predictions (model, ts_key, key, actual, surprise, source) "
                 "VALUES ('loc_routine', ?, 'day', ?, ?, 'simple')", (day(n), surprise, rank))


def test_surprise_is_ranked_against_earlier_days_of_the_same_phase(db):
    for n in range(61):
        add_day(db, n, away=lambda d, h: 0)
    for n in range(20, 60):                                          # settled from day 8, so all one phase
        scored(db, n, (n - 20) / 100)
    store.record_predictions(db, SPEC, None, model.simple(frames(60, away=lambda n, h: 0)), "simple")
    db.execute("UPDATE ml_predictions SET value = 0.5 WHERE ts_key LIKE ? AND key = ''", (f"{day(60)}%",))
    store.fill_actuals(db, SPEC)
    row = day_row(db, 60)
    assert row["actual"] == pytest.approx(np.log(2))                 # above every earlier day
    assert row["surprise"] == 1.0


NOW = noon(40)


def surprising(conn, *ranks):
    """40 days, the latest ones ranked: ``ranks`` from yesterday backwards."""
    for n in range(40):
        add_day(conn, n)
    for offset, rank in enumerate(ranks):
        scored(conn, 39 - offset, 1.0, rank)
    conn.commit()


def open_cards(conn):
    return conn.execute("SELECT * FROM review_queue WHERE kind = 'ml_surprise_day' ORDER BY ref_key").fetchall()


def test_one_card_a_date_within_the_weekly_cap(db):
    surprising(db, 0.96, 0.99, 1.0, 0.5)
    assert cards.raise_cards(db, NOW) == 2
    db.execute("UPDATE review_queue SET created_at = ?", (NOW.strftime("%Y-%m-%dT%H:%M:%SZ"),))
    assert [c["ref_key"] for c in open_cards(db)] == [day(37), day(38)]      # the two most surprising
    assert cards.raise_cards(db, NOW) == 0
    assert cards.raise_cards(db, NOW + timedelta(days=4)) == 0               # still the same week's cap
    assert len(open_cards(db)) == 2


def test_ordinary_and_old_days_raise_nothing(db):
    surprising(db, 0.94, None)
    scored(db, 2, 3.0, 1.0)
    assert cards.raise_cards(db, NOW) == 0


def test_an_answer_is_a_label_and_undo_withdraws_it(db):
    surprising(db, 1.0)
    cards.raise_cards(db, NOW)
    item = service._load(db, open_cards(db)[0]["id"])
    explanation = cards.explain(db, item)
    assert [a["id"] for a in explanation["actions"]][:7] == [f"reason_{k}" for k in cards.REASONS]
    done = cards.apply(db, item, "reason_ill", {}, {})
    label = db.execute("SELECT * FROM ml_labels WHERE superseded_by IS NULL").fetchone()
    assert (label["kind"], label["ref_key"], label["value"]) == ("ml_surprise_day", day(39), "ill")
    assert json.loads(label["detail_json"])["rank"] == 1.0
    cards.undo(db, item, {"after": {"ledger": done["ledger"]}})
    assert db.execute("SELECT COUNT(*) FROM ml_labels WHERE superseded_by IS NULL").fetchone()[0] == 0
    assert cards.apply(db, item, "snooze", {}, {}) is None
