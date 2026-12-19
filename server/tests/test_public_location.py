"""
test_public_location.py — public/location.py and its router.

The public point for a place is STABLE (grid cell + keyed fixed offset), delayed, and coarse, so averaging many
requests cannot recover the real position (audit TN-004), and history cannot trace a precise route.
"""
import sqlite3
import statistics
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import patch

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

import config.general as general
from public import location, router as public_router
from public.location import _cell, _fuzz, get_latest_location, get_location_history
from util import haversine_km

RAW_LAT, RAW_LON = 51.5074, -0.1278  # London
NOW = datetime(2026, 12, 1, 12, 0, tzinfo=timezone.utc)
DELAY = timedelta(hours=general.PUBLIC_LOCATION_DELAY_HOURS)

DDL = """
    CREATE TABLE location_overland (id INTEGER PRIMARY KEY AUTOINCREMENT, timestamp TEXT NOT NULL,
                                    latitude REAL NOT NULL, longitude REAL NOT NULL);
    CREATE TABLE location_shortcuts (timestamp TEXT NOT NULL, latitude REAL NOT NULL, longitude REAL NOT NULL);
    CREATE TABLE location_noise (overland_id INTEGER NOT NULL, tier INTEGER NOT NULL, reason TEXT NOT NULL);
"""


@pytest.fixture(autouse=True)
def fixed_key():
    with patch.object(location, "settings", SimpleNamespace(public_location_key=None, upload_token="test-upload-token")):
        yield


@pytest.fixture
def db():
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.executescript(DDL)
    with patch("public.location.get_conn", return_value=conn):
        yield conn


def ts(dt):
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def add(conn, when, lat=RAW_LAT, lon=RAW_LON, table="location_overland"):
    cur = conn.execute(f"INSERT INTO {table} (timestamp, latitude, longitude) VALUES (?, ?, ?)", (ts(when), lat, lon))
    return cur.lastrowid


def flag(conn, overland_id, tier=3):
    conn.execute("INSERT INTO location_noise VALUES (?, ?, 'x')", (overland_id, tier))


# ---------------------------------------------------------------------------
# The fuzz itself
# ---------------------------------------------------------------------------

class TestStableFuzz:
    def test_same_input_always_gives_the_same_output(self):
        assert len({_fuzz(RAW_LAT, RAW_LON) for _ in range(500)}) == 1

    def test_averaging_many_requests_recovers_nothing_new(self):
        """The audit's attack: average many samples. Here every sample is identical, so the 'average' is just the
        one published point, however many requests are made."""
        samples = [_fuzz(RAW_LAT, RAW_LON) for _ in range(1000)]
        assert statistics.pstdev(s[0] for s in samples) == 0 and statistics.pstdev(s[1] for s in samples) == 0
        lat, lon = samples[0]
        assert haversine_km(RAW_LAT, RAW_LON, lat, lon) > 0.3        # and that point is not the real one

    def test_points_in_the_same_cell_share_one_public_point(self):
        (cell_a, _, _), (cell_b, _, _) = (_cell(RAW_LAT, RAW_LON, 10.0), _cell(RAW_LAT + 0.001, RAW_LON + 0.001, 10.0))
        assert cell_a == cell_b
        assert _fuzz(RAW_LAT, RAW_LON) == _fuzz(RAW_LAT + 0.001, RAW_LON + 0.001)

    def test_far_apart_points_get_different_public_points(self):
        assert _fuzz(RAW_LAT, RAW_LON) != _fuzz(48.8566, 2.3522)

    def test_error_is_bounded_by_cell_plus_offset(self):
        for lat, lon in [(51.5, -0.1), (-33.87, 151.2), (40.7, -74.0), (64.1, -21.9), (-0.2, 0.3), (35.7, 139.7)]:
            plat, plon = _fuzz(lat, lon)
            dist = haversine_km(lat, lon, plat, plon)
            assert dist <= general.PUBLIC_LOCATION_CELL_KM * 0.75 + general.PUBLIC_LOCATION_FUZZ_RADIUS_KM, (lat, lon, dist)

    @pytest.mark.parametrize("lat", [0.0, 51.5, 70.0])
    def test_cells_stay_roughly_square_at_any_latitude(self, lat):
        """Walk east until the cell changes: the distance between the two cell centres is ~PUBLIC_LOCATION_CELL_KM."""
        cell_km = general.PUBLIC_LOCATION_CELL_KM
        (row, col), c_lat, c_lon = _cell(lat, 10.0, cell_km)
        lon = c_lon
        for _ in range(4000):
            lon += 0.002
            (r2, c2), _, n_lon = _cell(lat, lon, cell_km)
            if c2 != col:
                break
        assert r2 == row
        width = haversine_km(c_lat, c_lon, c_lat, n_lon)
        assert 0.8 * cell_km <= width <= 1.2 * cell_km, (lat, width)

    def test_different_keys_give_different_offsets(self):
        a = _fuzz(RAW_LAT, RAW_LON)
        with patch.object(location, "settings", SimpleNamespace(public_location_key="another-key", upload_token="x")):
            b = _fuzz(RAW_LAT, RAW_LON)
        assert a != b

    def test_an_explicit_key_overrides_the_derived_one(self):
        with patch.object(location, "settings", SimpleNamespace(public_location_key="k1", upload_token="one")):
            a = _fuzz(RAW_LAT, RAW_LON)
        with patch.object(location, "settings", SimpleNamespace(public_location_key="k1", upload_token="two")):
            assert _fuzz(RAW_LAT, RAW_LON) == a

    def test_longitude_wraps_at_the_date_line(self):
        _, lon = _fuzz(0.0, 179.99)
        assert -180 <= lon <= 180


# ---------------------------------------------------------------------------
# Latest
# ---------------------------------------------------------------------------

class TestLatest:
    def test_no_rows_returns_none(self, db):
        assert get_latest_location(NOW) is None

    def test_a_position_newer_than_the_delay_is_not_used(self, db):
        add(db, NOW - timedelta(minutes=5))
        assert get_latest_location(NOW) is None

    def test_uses_the_newest_position_that_is_old_enough(self, db):
        add(db, NOW - timedelta(minutes=5), 10.0, 10.0)                  # too new
        add(db, NOW - DELAY - timedelta(hours=1), 1.0, 1.0)              # eligible but older
        add(db, NOW - DELAY - timedelta(minutes=1))                      # newest eligible
        result = get_latest_location(NOW)
        assert result["last_synced"] == ts(NOW - DELAY - timedelta(minutes=1))
        assert (result["latitude"], result["longitude"]) == _fuzz(RAW_LAT, RAW_LON)

    @pytest.mark.parametrize("tier", [1, 2, 3])
    def test_a_flagged_overland_fix_is_never_the_latest_position(self, db, tier):
        add(db, NOW - DELAY - timedelta(hours=2), lat=RAW_LAT, lon=RAW_LON)
        bad = add(db, NOW - DELAY - timedelta(minutes=5), lat=RAW_LAT + 1, lon=RAW_LON + 1)
        flag(db, bad, tier)
        got = get_latest_location(NOW)
        assert (got["latitude"], got["longitude"]) == _fuzz(RAW_LAT, RAW_LON)
        assert got["last_synced"] == ts(NOW - DELAY - timedelta(hours=2))

    def test_both_tables_are_considered(self, db):
        add(db, NOW - DELAY - timedelta(hours=2), table="location_overland")
        add(db, NOW - DELAY - timedelta(hours=1), table="location_shortcuts")
        assert get_latest_location(NOW)["last_synced"] == ts(NOW - DELAY - timedelta(hours=1))

    def test_never_returns_the_raw_position(self, db):
        add(db, NOW - DELAY - timedelta(hours=1))
        r = get_latest_location(NOW)
        assert (r["latitude"], r["longitude"]) != (RAW_LAT, RAW_LON)

    def test_repeated_calls_are_identical(self, db):
        add(db, NOW - DELAY - timedelta(hours=1))
        assert len({tuple(get_latest_location(NOW).items()) for _ in range(50)}) == 1


# ---------------------------------------------------------------------------
# History
# ---------------------------------------------------------------------------

class TestHistory:
    def test_no_rows_returns_empty_list(self, db):
        assert get_location_history(NOW - timedelta(days=5), NOW) == []

    def test_flagged_overland_fixes_are_left_out_of_the_history(self, db):
        add(db, NOW - DELAY - timedelta(hours=3), lat=RAW_LAT, lon=RAW_LON)
        bad = add(db, NOW - DELAY - timedelta(hours=2), lat=RAW_LAT + 2, lon=RAW_LON + 2)
        flag(db, bad)
        add(db, NOW - DELAY - timedelta(hours=1), lat=RAW_LAT, lon=RAW_LON)
        pts = get_location_history(NOW - timedelta(days=1), NOW)
        assert len(pts) == 1      # the spike never becomes a cell of its own; the two good fixes share one

    def test_recent_points_are_withheld(self, db):
        add(db, NOW - timedelta(minutes=30))
        assert get_location_history(NOW - timedelta(days=5), NOW) == []

    def test_dense_points_in_one_cell_collapse_to_one(self, db):
        base = NOW - timedelta(days=2)
        for i in range(200):
            add(db, base + timedelta(minutes=i), RAW_LAT + i * 1e-5, RAW_LON)       # ~1 m steps, same cell
        result = get_location_history(NOW - timedelta(days=5), NOW)
        assert len(result) == 1 and result[0]["timestamp"] == ts(base)

    def test_moving_between_cells_gives_one_point_per_visit_in_order(self, db):
        base = NOW - timedelta(days=3)
        add(db, base, 51.5, -0.1)
        add(db, base + timedelta(hours=1), 48.85, 2.35)      # Paris
        add(db, base + timedelta(hours=2), 48.851, 2.351)    # still Paris
        add(db, base + timedelta(hours=3), 52.52, 13.40)     # Berlin
        result = get_location_history(NOW - timedelta(days=5), NOW)
        assert [p["timestamp"] for p in result] == [ts(base), ts(base + timedelta(hours=1)), ts(base + timedelta(hours=3))]

    def test_points_are_never_raw(self, db):
        add(db, NOW - timedelta(days=2))
        p = get_location_history(NOW - timedelta(days=5), NOW)[0]
        assert (p["latitude"], p["longitude"]) != (RAW_LAT, RAW_LON)

    def test_since_is_clamped_to_the_maximum_window(self, db):
        add(db, NOW - timedelta(days=general.PUBLIC_LOCATION_HISTORY_MAX_DAYS + 20), 10.0, 10.0)   # too old
        add(db, NOW - timedelta(days=5))
        result = get_location_history(datetime(2020, 1, 1, tzinfo=timezone.utc), NOW)
        assert len(result) == 1 and result[0]["timestamp"] == ts(NOW - timedelta(days=5))

    def test_naive_since_is_treated_as_utc(self, db):
        add(db, NOW - timedelta(days=2))
        assert len(get_location_history((NOW - timedelta(days=5)).replace(tzinfo=None), NOW)) == 1

    def test_a_month_of_dense_data_is_small(self, db):
        base = NOW - timedelta(days=20)
        for i in range(0, 20 * 24 * 12):                        # a point every 5 minutes for 20 days
            add(db, base + timedelta(minutes=5 * i))
        assert len(get_location_history(NOW - timedelta(days=30), NOW)) == 1


# ---------------------------------------------------------------------------
# Router: real-client rate limiting and caching
# ---------------------------------------------------------------------------

@pytest.fixture
def client():
    app = FastAPI()
    app.include_router(public_router.router, prefix="/public")
    app.state.limiter = public_router.limiter
    from slowapi import _rate_limit_exceeded_handler
    from slowapi.errors import RateLimitExceeded
    app.add_exception_handler(RateLimitExceeded, _rate_limit_exceeded_handler)
    public_router._cache.clear()
    public_router.limiter.reset()
    with TestClient(app) as c:
        yield c
    public_router._cache.clear()


def test_the_limiter_keys_on_the_real_client_not_the_socket_peer():
    from middleware import get_rate_limit_key
    assert public_router.limiter._key_func is get_rate_limit_key


def test_one_client_hitting_the_limit_does_not_block_another(client):
    with patch.object(public_router, "get_latest_location", return_value={"latitude": 1.0, "longitude": 2.0, "last_synced": "x"}):
        for _ in range(30):
            assert client.get("/public/location", headers={"CF-Connecting-IP": "1.1.1.1"}).status_code == 200
        assert client.get("/public/location", headers={"CF-Connecting-IP": "1.1.1.1"}).status_code == 429
        assert client.get("/public/location", headers={"CF-Connecting-IP": "2.2.2.2"}).status_code == 200


def test_latest_is_cached_between_requests(client):
    calls = []

    def fake():
        calls.append(1)
        return {"latitude": 1.0, "longitude": 2.0, "last_synced": "x"}

    with patch.object(public_router, "get_latest_location", fake):
        client.get("/public/location", headers={"CF-Connecting-IP": "3.3.3.3"})
        client.get("/public/location", headers={"CF-Connecting-IP": "3.3.3.3"})
    assert len(calls) == 1


def test_history_cache_does_not_grow_without_bound(client):
    with patch.object(public_router, "get_location_history", return_value=[]):
        for day in range(1, 29):
            for month in (1, 2):
                client.get(f"/public/location?since=2026-0{month}-{day:02d}", headers={"CF-Connecting-IP": f"9.9.{month}.{day}"})
    assert len(public_router._cache) <= public_router._CACHE_MAX


def test_invalid_since_is_a_400(client):
    assert client.get("/public/location?since=garbage", headers={"CF-Connecting-IP": "4.4.4.4"}).status_code == 400
