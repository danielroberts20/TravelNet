"""The owner's names for day types (L23): they follow the days, and a group that has changed is asked about again."""
import json
from unittest.mock import patch

import pytest

from database.review import ml_day_type_name as cards
from database.review import service
from database.review.queue import table as queue
from ml.location.embeddings import data, names
from test_model_framework import db as framework_db  # noqa: F401  (the invented database)

DAYS = [f"2030-{month:02d}-{day:02d}" for month in (1, 2) for day in range(1, 29, 2)]   # 28 days


@pytest.fixture
def db(framework_db, tmp_path):  # noqa: F811
    from database.review.actions import table as actions
    path = framework_db.execute("PRAGMA database_list").fetchone()[2]
    with patch("database.connection.DB_FILE", path):
        queue.init()
        actions.init()
    framework_db.execute("CREATE TABLE IF NOT EXISTS known_places (id INTEGER PRIMARY KEY, label TEXT)")
    framework_db.commit()
    yield framework_db


def _store(conn, groups: dict[int, list[str]], run=1):
    """A night's rows as predict would give them: each group's days."""
    rows = [{"groups": [{"group": g, "n_days": len(d), "missing_share": 0.0, "stands_out": [
        {"key": "away_evening", "label": "share of the evening away", "group": 0.9, "usual": 0.2, "higher": True}]}
        for g, d in groups.items()]}]
    rows += [{"date": d, "code": [float(g)], "x": 0.0, "y": 0.0, "group": g, "error": 0.1, "sure": 0.9,
              "similar": None, "matches": []} for g, days in groups.items() for d in days]
    data.store(conn, run, rows)
    conn.commit()


def _trained(conn, steadiness=0.99):
    conn.execute("INSERT INTO ml_runs (model, version, status, started_at, params_json, scores_json, serving) "
                 "VALUES ('loc_embeddings', '1', 'success', '2030-03-01T00:00:00Z', ?, ?, 1)",
                 (json.dumps({"method": "pca"}), json.dumps({"simple": {"steadiness": steadiness}})))
    conn.commit()


def _open(conn):
    return [dict(r) for r in conn.execute(
        "SELECT id, status FROM review_queue WHERE kind = ? AND status = 'open' ORDER BY id", (cards.KIND,))]


def _names(conn):
    return dict(tuple(r) for r in conn.execute("SELECT group_id, name FROM ml_day_groups WHERE active = 1"))


def _card(conn, item_id):
    return service.detail(conn, item_id)["item"]["explanation"]


def test_one_card_a_group_and_the_name_lands_on_it(db):
    _store(db, {0: DAYS[:14], 1: DAYS[14:]})
    _trained(db)
    assert cards.raise_cards(db) == 2
    assert cards.raise_cards(db) == 0
    first, second = _open(db)
    card = _card(db, first["id"])
    assert len(card["evidence"]["table"]["rows"]) == cards.TYPICAL
    assert "share of the evening away 90% (all days 20%)" in card["reason"]
    service.perform(db, first["id"], "rename", {"name": "  Long   evenings "})
    assert _names(db) == {0: "Long evenings", 1: None}
    try:
        service.perform(db, second["id"], "rename", {"name": "long evenings"})
        raise AssertionError("two groups took one name")
    except ValueError:
        pass


def test_a_name_follows_its_days_to_a_new_number(db):
    _store(db, {0: DAYS[:14], 1: DAYS[14:]})
    _trained(db)
    cards.raise_cards(db)
    service.perform(db, _open(db)[0]["id"], "rename", {"name": "Home"})
    _store(db, {4: DAYS[1:14], 1: [DAYS[0], *DAYS[14:]]}, run=2)
    assert _names(db) == {1: None, 4: "Home"}
    assert cards.raise_cards(db) == 0                          # the other group's card is still open


def test_a_group_that_changed_is_asked_again(db):
    _store(db, {0: DAYS[:20], 1: DAYS[20:]})
    _trained(db)
    cards.raise_cards(db)
    first, second = _open(db)
    service.perform(db, first["id"], "rename", {"name": "Home"})
    service.perform(db, second["id"], "dismiss", {"reason": "not_sure"})
    _store(db, {0: DAYS[:8], 2: DAYS[8:20], 1: DAYS[20:]}, run=2)
    assert _names(db)[0] is None and _names(db)[2] == "Home"    # most of the named days went to the new group
    _store(db, {0: DAYS[:7], 2: DAYS[7:13], 3: DAYS[13:20], 1: DAYS[20:]}, run=3)
    assert set(_names(db).values()) == {None}
    assert cards.raise_cards(db) == 3                           # not the dismissed group
    asked = {_card(db, i["id"])["headline"]: i["id"] for i in _open(db)}
    again = asked["Is this still “Home”?"]
    assert len(asked) == 2                                      # two new ones share the plain headline
    service.perform(db, again, "keep_name", {})
    assert "Home" in _names(db).values()


def test_undo_takes_the_name_away(db):
    _store(db, {0: DAYS})
    _trained(db)
    cards.raise_cards(db)
    item = _open(db)[0]["id"]
    service.perform(db, item, "rename", {"name": "All"})
    action = db.execute("SELECT MAX(id) FROM review_actions").fetchone()[0]
    service.undo(db, action)
    assert _names(db) == {0: None}
    assert [i["id"] for i in _open(db)] == [item]


def test_no_cards_while_the_groups_do_not_hold_together(db):
    _store(db, {0: DAYS})
    _trained(db, steadiness=0.6)
    assert cards.raise_cards(db) == 0
