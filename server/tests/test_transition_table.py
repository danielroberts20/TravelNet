"""country_transitions writes: a rewalk must not record the same crossing twice."""
from unittest.mock import patch

from database.transition.country.table import CountryTransitionRecord, table


def _record(code, entered_at):
    return CountryTransitionRecord(country_code=code, country=code, entered_at=entered_at,
                                   entry_lat=0.0, entry_lon=0.0, entry_place_id=None)


def _rows(conn):
    return [tuple(r) for r in conn.execute(
        "SELECT country_code, entered_at, departed_at FROM country_transitions ORDER BY entered_at")]


def test_a_crossing_that_moved_is_not_recorded_again(tmp_path):
    with patch("database.connection.DB_FILE", tmp_path / "t.db"):
        from database.connection import get_conn
        from database.places.table import table as geo
        geo.init()
        table.init()
        assert table.insert(_record("aa", "2030-01-01T00:00:00Z"))
        assert table.insert(_record("bb", "2030-02-01T00:00:00Z"))
        assert not table.insert(_record("bb", "2030-02-01T00:20:00Z"))       # first fix later flagged as noise
        assert not table.insert(_record("bb", "2030-01-31T23:50:00Z"))       # or an earlier one recovered
        assert table.insert(_record("aa", "2030-03-01T00:00:00Z"))           # a real return
        # A rewalk replaying the first departure must not close the later visit.
        table.update_departed_at("aa", "2030-02-01T00:00:00Z")
        table.update_departed_at("aa", "2030-02-01T00:00:00Z")
        assert [(c, d) for c, _, d in _rows(get_conn())] == [("aa", "2030-02-01T00:00:00Z"), ("bb", None), ("aa", None)]
