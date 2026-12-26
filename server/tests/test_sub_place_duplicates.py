"""The duplicate_spot card. Invented places and coordinates only."""

import json

import pytest

from database.location.sub_places.table import SubPlaceRecord, table as subs_table
from database.location.visit_sub_places.table import VisitSubPlaceRecord, table as rows_table
from database.review import sub_place_scan as scan
from database.review.sub_place_duplicates import alike
from test_sub_place_review import M, act, at, db, items, points, scalar, undo, visit  # noqa: F401


@pytest.mark.parametrize("a, b, same", [
    ("Ann's Cafe", "anns cafe", True), ("The Anchor", "Anchor", True), ("Bookshop", "Bookshp", True),
    ("Cabin 22", "Cabin 23", False), ("Gate A", "Gate B", False), ("Pool", "New Pool", False),
    ("Beach", "Public Beach", False), ("Bar", "Bay", False),
])
def test_which_names_are_alike(a, b, same):
    assert alike(a, b) is same


def pair():
    first = subs_table.insert(SubPlaceRecord(known_place_id=1, name="Kiosk", latitude=0.0, longitude=0.0, radius_m=30))
    second = subs_table.insert(SubPlaceRecord(known_place_id=1, name="kiosk", latitude=100 * M, longitude=0.0,
                                              radius_m=20, notes="by the gate"))
    for n, sub in enumerate((first, first, second), start=1):
        visit(n, points(0, 20, metres=0 if sub == first else 100, day=n))
        rows_table.insert(VisitSubPlaceRecord(visit_id=n, sub_place_id=sub, source="manual",
                                              arrived_at=at(0, n), departed_at=at(20, n)))
    scan.scan()
    (item,) = items("duplicate_spot")
    return first, second, item


def row(sub):
    return scalar(f"SELECT radius_m || '/' || COALESCE(notes, '') || '/' || (archived_at IS NULL) FROM sub_places WHERE id = {sub}")


def test_merging_moves_the_visits_and_undo_splits_them(db):
    first, second, item = pair()
    done = act(item["id"], "merge")
    assert row(first) == "76/by the gate/1"
    assert row(second).endswith("/0")
    on_second = f"SELECT COUNT(*) FROM visit_sub_places WHERE sub_place_id = {second} AND source = 'manual' AND removed_at IS NULL"
    assert scalar(on_second) == 0
    undo(done["action_id"])
    assert row(first) == "30//1"
    assert row(second) == "20/by the gate/1"
    assert scalar(on_second) == 1


def test_renaming_and_keeping_both(db):
    first, second, item = pair()
    with pytest.raises(ValueError):
        act(item["id"], "rename_second", {"name": "Kiosk."})
    done = act(item["id"], "rename_second", {"name": "North hut"})
    scan.scan()
    assert items("duplicate_spot") == []
    undo(done["action_id"])
    assert scalar(f"SELECT name FROM sub_places WHERE id = {second}") == "kiosk"
    act(item["id"], "keep_both")
    scan.scan()
    assert items("duplicate_spot") == []


def test_the_place_itself_widens_its_own_circle(db):
    sub = subs_table.insert(SubPlaceRecord(known_place_id=1, name="Park", latitude=0.0, longitude=0.0, radius_m=30))
    for n in range(2):
        visit(n + 1, points(0, 40, metres=100, day=n))
    scan.scan()
    (item,) = items("new_spot")
    done = act(item["id"], "mark_main")
    assert scalar("SELECT COUNT(*) FROM sub_places") == 1
    assert scalar(f"SELECT radius_m FROM sub_places WHERE id = {sub}") > 30
    undo(done["action_id"])
    assert scalar(f"SELECT radius_m FROM sub_places WHERE id = {sub}") == 30
