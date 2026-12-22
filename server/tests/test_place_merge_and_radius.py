"""
test_place_merge_and_radius.py — per-place radius, add-at, merge and visit sub-places.

Covers the 2026-12 places revamp (plans/PLACES_AND_MAP.md):
  - stitch_visits (pure): gaps, overlaps, open visits
  - get_nearest_known_place / get_all_open_visits honour radius_m, superseded rows, deleted places
  - auto_radius_m clamps; shadow mode stores no radius
  - find_stretches (pure) and attribute_visit (shadow vs live)
  - routes: PATCH centre/radius, add-at (409 / force), merge (dry run, real), visit sub-places
"""

import sqlite3
from contextlib import ExitStack
from unittest.mock import patch

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from auth import require_upload_token
from database.location.known_places.table import KnownPlacesTable
from database.location.sub_places.table import SubPlacesTable
from database.location.visit_sub_places.table import VisitSubPlacesTable
from database.location.known_places.merge import stitch_visits, merge_places
from database.location.sub_places.attribution import find_stretches, attribute_visit
from upload.places import router as places_router
import triggers.location_change as lc

BASE = (51.5000, -0.1000)
NEAR_150 = (51.50135, -0.1000)      # ~150 m north
FAR_400 = (51.50360, -0.1000)       # ~400 m north

MODULES = [
    "database.location.known_places.table",
    "database.location.known_places.merge",
    "database.location.sub_places.table",
    "database.location.visit_sub_places.table",
    "database.location.sub_places.attribution",
    "upload.places.router",
    "triggers.location_change",
]


@pytest.fixture
def db():
    conn = sqlite3.connect(":memory:", check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("CREATE TABLE places (id INTEGER PRIMARY KEY, display_name TEXT, geocoded_at TEXT, timezone TEXT, lat_snap REAL, lon_snap REAL, locality TEXT)")
    conn.execute("CREATE TABLE location_unified (timestamp TEXT, latitude REAL, longitude REAL, altitude REAL)")
    conn.execute("CREATE VIEW location_unified_clean AS SELECT *, NULL AS accuracy FROM location_unified")
    with ExitStack() as stack:
        for m in MODULES:
            stack.enter_context(patch(f"{m}.get_conn", return_value=conn))
        stack.enter_context(patch("database.location.known_places.merge.get_place_id", return_value=None))
        stack.enter_context(patch("triggers.location_change.get_place_id", return_value=None))
        kp = KnownPlacesTable()
        kp.init()
        kp.init_cleaned_view()
        SubPlacesTable().init()
        VisitSubPlacesTable().init()
        yield conn
    conn.close()


def _place(db, lat, lon, label=None, radius=None, first_seen="2026-07-01T00:00:00Z"):
    return db.execute(
        "INSERT INTO known_places (label, latitude, longitude, first_seen, radius_m) VALUES (?, ?, ?, ?, ?)",
        (label, lat, lon, first_seen, radius)).lastrowid


def _visit(db, place_id, arrived, departed=None):
    return db.execute("INSERT INTO place_visits (known_place_id, arrived_at, departed_at) VALUES (?, ?, ?)",
                      (place_id, arrived, departed)).lastrowid


def _t(h, m=0):
    return f"2026-07-01T{h:02d}:{m:02d}:00Z"


# -- stitch_visits ------------------------------------------------------------

def test_stitch_joins_small_gaps_and_overlaps():
    v = [dict(arrived_at=_t(10), departed_at=_t(11)),
         dict(arrived_at=_t(11, 20), departed_at=_t(12)),        # 20 min gap -> joined
         dict(arrived_at=_t(11, 30), departed_at=_t(11, 45)),    # overlap -> joined
         dict(arrived_at=_t(14), departed_at=_t(15))]            # 2 h gap -> new
    out = stitch_visits(v, 30)
    assert [(s.arrived_at, s.departed_at, len(s.members)) for s in out] == [
        (_t(10), _t(12), 3), (_t(14), _t(15), 1)]
    assert out[0].duration_mins == 120


def test_stitch_open_visit_keeps_group_open():
    out = stitch_visits([dict(arrived_at=_t(10), departed_at=_t(11)),
                         dict(arrived_at=_t(11, 10), departed_at=None),
                         dict(arrived_at=_t(18), departed_at=_t(19))], 30)
    assert len(out) == 1 and out[0].departed_at is None


# -- detection uses each place's radius ----------------------------------------

def test_nearest_uses_own_radius(db):
    small = _place(db, *BASE, radius=100)
    with patch.object(lc, "LOCATION_CHANGE_RADIUS_M", 500):
        assert lc.get_nearest_known_place(*NEAR_150) is None      # outside its 100 m
        db.execute("UPDATE known_places SET radius_m = NULL WHERE id = ?", (small,))
        assert lc.get_nearest_known_place(*NEAR_150)["id"] == small  # global 500 m


def test_large_place_catches_far_point(db):
    big = _place(db, *BASE, radius=600)
    with patch.object(lc, "LOCATION_CHANGE_RADIUS_M", 100):
        assert lc.get_nearest_known_place(*FAR_400)["id"] == big


def test_open_visits_skip_superseded_and_deleted(db):
    a = _place(db, *BASE)
    b = _place(db, *FAR_400)
    keep = _visit(db, a, _t(10))
    gone = _visit(db, b, _t(10))
    db.execute("UPDATE place_visits SET superseded_by = ? WHERE id = ?", (keep, gone))
    c = _place(db, 10.0, 10.0)
    _visit(db, c, _t(9))
    db.execute("UPDATE known_places SET deleted_at = 'x' WHERE id = ?", (c,))
    rows = lc.get_all_open_visits()
    assert [r["id"] for r in rows] == [keep]
    assert len(rows[0]) == 6   # radius_m travels with the visit


def test_last_in_radius_uses_visit_radius(db):
    for i, pt in enumerate([BASE, NEAR_150, NEAR_150, NEAR_150]):
        db.execute("INSERT INTO location_unified VALUES (?, ?, ?, NULL)", (_t(10, i * 10), *pt))
    with patch.object(lc, "LOCATION_CHANGE_RADIUS_M", 500), patch.object(lc, "LOCATION_DEPARTURE_CONFIRMATION_MINS", 10):
        assert lc.get_last_in_radius_timestamp(*BASE, _t(10), 100) == _t(10)
        assert lc.get_last_in_radius_timestamp(*BASE, _t(10), None) == _t(10, 30)


def test_auto_radius_clamped(db):
    for i in range(10):
        db.execute("INSERT INTO location_unified VALUES (?, ?, ?, NULL)", (_t(10, i), *BASE))
    with patch.object(lc.general, "LOCATION_AUTO_RADIUS_MIN_M", 250), patch.object(lc.general, "LOCATION_AUTO_RADIUS_MAX_M", 500):
        assert lc.auto_radius_m(*BASE, _t(10), _t(11)) == 250
        for i in range(10):
            db.execute("INSERT INTO location_unified VALUES (?, ?, ?, NULL)", (_t(10, 30 + i), 51.51, -0.1))
        assert lc.auto_radius_m(*BASE, _t(10), _t(11)) == 500


def test_new_place_shadow_stores_no_radius(db):
    for i in range(10):
        db.execute("INSERT INTO location_unified VALUES (?, ?, ?, NULL)", (_t(10, i), *BASE))
    with patch.object(lc.general, "LOCATION_AUTO_RADIUS_MODE", "shadow"), patch.object(lc, "dispatch"):
        lc._handle_new_place(*BASE, _t(10), _t(10, 9))
    with patch.object(lc.general, "LOCATION_AUTO_RADIUS_MODE", "live"), patch.object(lc, "dispatch"):
        lc._handle_new_place(*FAR_400, _t(10), _t(10, 9))
    radii = [r[0] for r in db.execute("SELECT radius_m FROM known_places ORDER BY id")]
    assert radii[0] is None and radii[1] is not None


# -- sub-place attribution -------------------------------------------------------

def _pts(spec):
    return [dict(timestamp=_t(10, m), latitude=lat, longitude=lon) for m, (lat, lon) in spec]


def test_find_stretches_dwell_and_tolerance():
    sp = dict(latitude=BASE[0], longitude=BASE[1], radius_m=50)
    pts = _pts([(0, BASE), (3, BASE), (5, FAR_400), (6, BASE), (12, BASE),   # 2-min exit tolerated
                (20, FAR_400), (30, BASE), (31, BASE)])                     # 1-min stretch too short
    assert find_stretches(pts, sp, 5, 3) == [(_t(10, 0), _t(10, 12))]


def test_find_stretches_needs_coordinates():
    assert find_stretches(_pts([(0, BASE)]), dict(latitude=None, longitude=None, radius_m=50), 5, 3) == []


def test_attribute_visit_shadow_then_live(db):
    p = _place(db, *BASE)
    v = _visit(db, p, _t(10), _t(10, 30))
    db.execute("INSERT INTO sub_places (known_place_id, name, latitude, longitude, radius_m, created_at) "
               "VALUES (?, 'Cafe', ?, ?, 50, 'x')", (p, *BASE))
    for m in range(0, 30, 2):
        db.execute("INSERT INTO location_unified VALUES (?, ?, ?, NULL)", (_t(10, m), *BASE))
    assert len(attribute_visit(v, mode="shadow")) == 1
    assert db.execute("SELECT COUNT(*) FROM visit_sub_places").fetchone()[0] == 0
    attribute_visit(v, mode="live")
    attribute_visit(v, mode="live")   # idempotent
    assert db.execute("SELECT source FROM visit_sub_places").fetchall()[0][0] == "auto"
    assert db.execute("SELECT COUNT(*) FROM visit_sub_places").fetchone()[0] == 1
    assert attribute_visit(v, mode="off") == []


# -- merge -------------------------------------------------------------------------

def _two_camps(db):
    a = _place(db, *BASE, label="North Lodge", first_seen="2026-06-01T00:00:00Z")
    b = _place(db, *NEAR_150, label="South Annex", radius=80)
    db.execute("INSERT INTO sub_places (known_place_id, name, latitude, longitude, radius_m, created_at) "
               "VALUES (?, 'Dining hall', ?, ?, 30, 'x')", (a, *BASE))
    v1 = _visit(db, a, _t(8), _t(9))
    v2 = _visit(db, b, _t(9, 10), _t(12))
    v3 = _visit(db, a, _t(12, 5), None)   # open
    db.execute("UPDATE known_places SET current_visit_id = ? WHERE id = ?", (v3, a))
    return a, b, (v1, v2, v3)


def test_merge_dry_run_writes_nothing(db):
    a, b, _ = _two_camps(db)
    before = db.execute("SELECT COUNT(*) FROM known_places").fetchone()[0]
    s = merge_places([a, b], "Camp", *BASE, 900, dry_run=True)
    assert s["visits_before"] == 3 and s["visits_after"] == 1 and s["open_visit"] and s["sub_places_moved"] == 1
    assert db.execute("SELECT COUNT(*) FROM known_places").fetchone()[0] == before


def test_merge_moves_everything_to_parent(db):
    a, b, (v1, v2, v3) = _two_camps(db)
    s = merge_places([a, b], "Camp", *BASE, 900)
    parent = s["parent_id"]
    kp = dict(db.execute("SELECT * FROM known_places WHERE id = ?", (parent,)).fetchone())
    assert kp["radius_m"] == 900 and kp["first_seen"] == "2026-06-01T00:00:00Z" and kp["visit_count"] == 1
    new = db.execute("SELECT id, arrived_at, departed_at FROM place_visits_cleaned").fetchall()
    assert [(r["arrived_at"], r["departed_at"]) for r in new] == [(_t(8), None)]
    assert kp["current_visit_id"] == new[0]["id"]
    assert {r[0] for r in db.execute("SELECT superseded_by FROM place_visits WHERE id IN (?,?,?)", (v1, v2, v3))} == {new[0]["id"]}
    children = db.execute("SELECT merged_into, deleted_at, current_visit_id FROM known_places WHERE id IN (?, ?)", (a, b)).fetchall()
    assert all(c[0] == parent and c[1] and c[2] is None for c in children)
    subs = {r["name"]: r["radius_m"] for r in db.execute("SELECT name, radius_m FROM sub_places WHERE known_place_id = ?", (parent,))}
    assert subs == {"North Lodge": 50, "South Annex": 80, "Dining hall": 30}
    merge_rows = db.execute("SELECT COUNT(*) FROM visit_sub_places WHERE source = 'merge'").fetchone()[0]
    assert merge_rows == 3
    # the parent's open visit is the only one departure checks will see
    assert [r["id"] for r in lc.get_all_open_visits()] == [new[0]["id"]]


def test_merge_rejects_deleted_or_repeated(db):
    a, b, _ = _two_camps(db)
    from database.location.known_places.merge import MergeError
    with pytest.raises(MergeError):
        merge_places([a, a], "X", *BASE, 500)
    db.execute("UPDATE known_places SET deleted_at = 'x' WHERE id = ?", (b,))
    with pytest.raises(MergeError):
        merge_places([a, b], "X", *BASE, 500)


# -- routes -------------------------------------------------------------------------

@pytest.fixture
def client(db):
    app = FastAPI()
    app.include_router(places_router.router, prefix="/upload/places")
    app.dependency_overrides[require_upload_token] = lambda: None
    return TestClient(app)


def test_patch_centre_and_radius(client, db):
    p = _place(db, *BASE)
    r = client.patch(f"/upload/places/{p}", json={"latitude": NEAR_150[0], "longitude": NEAR_150[1], "radius_m": 250})
    assert r.status_code == 200 and r.json()["radius_m"] == 250 and r.json()["effective_radius_m"] == 250
    assert r.json()["latitude"] == NEAR_150[0]
    assert client.patch(f"/upload/places/{p}", json={"radius_m": 10}).status_code == 422
    assert client.patch(f"/upload/places/{p}", json={"latitude": 1.0}).status_code == 422
    r = client.patch(f"/upload/places/{p}", json={"radius_m": None})
    assert r.json()["radius_m"] is None and r.json()["effective_radius_m"] > 0


def test_add_at_conflict_and_force(client, db):
    _place(db, *BASE, radius=300)
    r = client.post("/upload/places/add-at", json={"latitude": NEAR_150[0], "longitude": NEAR_150[1], "label": "Shop"})
    assert r.status_code == 409
    r = client.post("/upload/places/add-at", json={"latitude": NEAR_150[0], "longitude": NEAR_150[1],
                                                   "label": "Shop", "radius_m": 60, "force": True})
    assert r.status_code == 200 and r.json()["label"] == "Shop" and r.json()["radius_m"] == 60
    assert r.json()["visit_count"] == 0


def test_merge_route(client, db):
    a, b, _ = _two_camps(db)
    body = {"place_ids": [a, b], "label": "Camp", "latitude": BASE[0], "longitude": BASE[1], "radius_m": 900}
    dry = client.post("/upload/places/merge", json={**body, "dry_run": True}).json()
    assert dry["visits_after"] == 1 and "parent_id" not in dry
    real = client.post("/upload/places/merge", json=body).json()
    assert real["place"]["label"] == "Camp" and real["place"]["radius_m"] == 900
    assert client.post("/upload/places/merge", json=body).status_code == 422   # already merged
    assert client.post("/upload/places/merge", json={**body, "radius_m": 5000}).status_code == 422


def test_visit_sub_place_routes(client, db):
    p = _place(db, *BASE)
    other = _place(db, *FAR_400)
    v = _visit(db, p, _t(10), _t(11))
    sp = db.execute("INSERT INTO sub_places (known_place_id, name, radius_m, created_at) VALUES (?, 'Cafe', 50, 'x')", (p,)).lastrowid
    sp_other = db.execute("INSERT INTO sub_places (known_place_id, name, radius_m, created_at) VALUES (?, 'Elsewhere', 50, 'x')", (other,)).lastrowid
    r = client.post(f"/upload/places/visits/{v}/sub-places", json={"sub_place_id": sp, "arrived_at": _t(10, 5)})
    assert r.status_code == 200 and r.json()["source"] == "manual" and r.json()["sub_place_name"] == "Cafe"
    assert client.post(f"/upload/places/visits/{v}/sub-places", json={"sub_place_id": sp, "arrived_at": _t(10, 5)}).status_code == 409
    assert client.post(f"/upload/places/visits/{v}/sub-places", json={"sub_place_id": sp_other}).status_code == 422
    assert client.post(f"/upload/places/visits/{v}/sub-places", json={"sub_place_id": sp, "arrived_at": "nope"}).status_code == 422
    rows = client.get(f"/upload/places/visits/{v}/sub-places").json()["sub_places"]
    assert len(rows) == 1
    assert client.delete(f"/upload/places/visits/{v}/sub-places/{rows[0]['id']}").status_code == 200
    assert client.get(f"/upload/places/visits/{v}/sub-places").json()["sub_places"] == []
    assert client.delete(f"/upload/places/visits/{v}/sub-places/{rows[0]['id']}").status_code == 404
    assert client.get("/upload/places/visits/999/sub-places").status_code == 404


def test_sub_places_listing_reports_place_radius(client, db):
    p = _place(db, *BASE, radius=700)
    assert client.get(f"/upload/places/{p}/sub-places").json()["parent_radius_m"] == 700
