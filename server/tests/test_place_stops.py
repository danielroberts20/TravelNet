import sqlite3

from database.location.sub_places import stops


def _db():
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.execute("CREATE TABLE place_visits_cleaned (id INTEGER, known_place_id INTEGER, arrived_at TEXT, departed_at TEXT)")
    conn.execute("CREATE TABLE location_unified_clean (timestamp TEXT, latitude REAL, longitude REAL, accuracy REAL)")
    conn.execute("INSERT INTO place_visits_cleaned VALUES (1, 7, '2026-01-01T10:00:00Z', '2026-01-01T11:00:00Z')")
    conn.execute("INSERT INTO place_visits_cleaned VALUES (2, 7, '2026-01-02T10:00:00Z', NULL)")
    for m in range(0, 31, 5):
        conn.execute("INSERT INTO location_unified_clean VALUES (?, 51.5, -0.1, 10)", (f"2026-01-01T10:{m:02d}:00Z",))
    return conn


def test_one_stop_per_still_stretch_and_open_visits_left_out():
    stops._cache.clear()
    assert stops.place_stops(_db(), 7) == [
        {"latitude": 51.5, "longitude": -0.1, "from": "2026-01-01T10:00:00Z", "minutes": 30}]
    assert stops.place_stops(_db(), 8) == []


def test_kept_until_the_visit_changes():
    stops._cache.clear()
    conn = _db()
    stops.place_stops(conn, 7)
    conn.execute("DELETE FROM location_unified_clean")
    assert len(stops.place_stops(conn, 7)) == 1
    conn.execute("UPDATE place_visits_cleaned SET departed_at = '2026-01-01T11:30:00Z' WHERE id = 1")
    assert stops.place_stops(conn, 7) == []
