"""The server-derived 'likely dead watch' flag and the missing-phone-heartbeat alert, plus the ticker job around them."""
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

import config.general as cfg
from database.device_events import derived, table as raw, tokens
from database.health.gap_events.table import init_schema as init_gap_events
from device_events import derive
from scheduled_tasks import check_device_events as job

REPO = Path(__file__).resolve().parents[2]
NOW = datetime(2026, 12, 19, 12, 0, tzinfo=timezone.utc)


def at(**delta) -> str:
    return derive.fmt(NOW - timedelta(**delta))


class Conn(sqlite3.Connection):
    """A connection that can carry the test's token id."""


@pytest.fixture
def db():
    conn = sqlite3.connect(":memory:", check_same_thread=False, factory=Conn)
    conn.row_factory = sqlite3.Row
    raw.init_schema(conn)
    tokens.init_schema(conn)
    derived.init_schema(conn)
    init_gap_events(conn)
    conn.execute("CREATE TABLE health_heart_rate (id INTEGER PRIMARY KEY, timestamp TEXT NOT NULL, avg_bpm REAL, source TEXT)")
    conn.token_id = tokens.issue_token(conn, "phone", ["phone-1", "watch-1"])[0]
    return conn


_n = [0]


def _id():
    _n[0] += 1
    return f"00000000-0000-0000-0000-{_n[0]:012d}"


def watch_sample(db, *, ago, level=0.05, charging="unplugged", received_ago=None, skew=0, device="watch-1"):
    received = at(**(received_ago or ago))
    raw.insert_battery(db, raw.BatteryRecord(
        id=_id(), device_id=device, device_kind="watch", level=level, charging_state=charging,
        recorded_at=at(**ago), created_at=at(**ago), received_at=received, token_id=db.token_id, clock_skew=bool(skew)))


def phone_heartbeat(db, *, ago, linked=True, device="phone-1", token_id=None):
    raw.insert_heartbeat(db, raw.HeartbeatRecord(
        id=_id(), device_id=device, sent_at=at(**ago), permission_status="granted", is_watch_linked=linked,
        app_version="1.0", created_at=at(**ago), received_at=at(**ago), token_id=token_id or db.token_id))


def phone_heartbeat_at(db, when: datetime):
    """The phone checks in at an absolute time (for tests that move the clock forward)."""
    t = derive.fmt(when)
    raw.insert_heartbeat(db, raw.HeartbeatRecord(
        id=_id(), device_id="phone-1", sent_at=t, permission_status="granted", is_watch_linked=True, app_version="1.0",
        created_at=t, received_at=t, token_id=db.token_id))


def phone_battery(db, *, ago):
    raw.insert_battery(db, raw.BatteryRecord(
        id=_id(), device_id="phone-1", device_kind="phone", level=0.8, charging_state="unplugged",
        recorded_at=at(**ago), created_at=at(**ago), received_at=at(**ago), token_id=db.token_id))


def heart_rate(db, *, ago):
    db.execute("INSERT INTO health_heart_rate (timestamp, avg_bpm, source) VALUES (?, 70, 'watch')", (at(**ago),))


def verdict(db):
    (v,) = derive.evaluate_watches(db, NOW)
    return v


# --- the likely-dead-watch rule ------------------------------------------------------------------------------------

def dead_scenario(db):
    """The textbook case: last reading 5% eight hours ago, phone heard 10 minutes ago, no heart rate since."""
    watch_sample(db, ago={"hours": 8}, level=0.05)
    phone_heartbeat(db, ago={"minutes": 10})


def test_flags_a_stale_low_watch_while_the_phone_keeps_reporting(db):
    dead_scenario(db)
    v = verdict(db)
    assert (v.likely_dead, v.reason, v.last_level) == (True, "likely_dead", 0.05)
    assert v.device_id == "watch-1" and v.phone_last_seen_at == at(minutes=10)
    assert v.health_gap is False                                # nothing corroborates yet, but the flag stands


def test_no_watch_samples_no_verdict(db):
    phone_heartbeat(db, ago={"minutes": 5})
    assert derive.evaluate_watches(db, NOW) == []


@pytest.mark.parametrize("name,setup,reason", [
    ("recent", lambda d: (watch_sample(d, ago={"hours": 2}, level=0.05), phone_heartbeat(d, ago={"minutes": 5})), "reporting"),
    ("stale_but_charged", lambda d: (watch_sample(d, ago={"hours": 9}, level=0.60), phone_heartbeat(d, ago={"minutes": 5})), "level_ok"),
    ("exactly_at_the_low_level", lambda d: (watch_sample(d, ago={"hours": 9}, level=0.10), phone_heartbeat(d, ago={"minutes": 5})), "level_ok"),
    ("was_charging", lambda d: (watch_sample(d, ago={"hours": 9}, level=0.04, charging="charging"), phone_heartbeat(d, ago={"minutes": 5})), "was_charging"),
    ("was_full", lambda d: (watch_sample(d, ago={"hours": 9}, level=0.04, charging="full"), phone_heartbeat(d, ago={"minutes": 5})), "was_charging"),
    ("phone_silent", lambda d: (watch_sample(d, ago={"hours": 9}, level=0.04), phone_heartbeat(d, ago={"hours": 5})), "phone_silent"),
    ("phone_never_heard", lambda d: watch_sample(d, ago={"hours": 9}, level=0.04), "phone_silent"),
    ("unlinked", lambda d: (watch_sample(d, ago={"hours": 9}, level=0.04), phone_heartbeat(d, ago={"minutes": 5}, linked=False)), "unlinked"),
])
def test_the_flag_needs_every_condition(db, name, setup, reason):
    setup(db)
    v = verdict(db)
    assert (v.likely_dead, v.reason) == (False, reason)


def test_a_phone_battery_sample_also_counts_as_the_phone_reporting(db):
    watch_sample(db, ago={"hours": 8}, level=0.05)
    phone_battery(db, ago={"minutes": 20})
    assert verdict(db).likely_dead is True


def test_heart_rate_after_the_last_sample_proves_the_watch_is_alive(db):
    dead_scenario(db)
    heart_rate(db, ago={"hours": 3})                            # well after the 5% reading
    v = verdict(db)
    assert (v.likely_dead, v.reason) == (False, "health_data_continues")


def test_heart_rate_just_around_the_last_sample_does_not_veto(db):
    dead_scenario(db)
    heart_rate(db, ago={"hours": 8, "minutes": -10})            # ten minutes after: inside the grace period
    heart_rate(db, ago={"hours": 9})                            # before it
    assert verdict(db).likely_dead is True


def test_an_open_watch_vitals_gap_corroborates(db):
    dead_scenario(db)
    db.execute("INSERT INTO health_gap_events (group_key, metrics, window_start, status, first_seen, last_seen) "
               "VALUES ('watch_vitals', '{}', ?, 'confirmed', ?, ?)", (at(hours=7), at(hours=1), at(hours=1)))
    assert verdict(db).health_gap is True


def test_a_gap_from_another_group_or_a_resolved_one_does_not_corroborate(db):
    dead_scenario(db)
    db.execute("INSERT INTO health_gap_events (group_key, metrics, window_start, status, first_seen, last_seen) VALUES "
               "('activity_totals', '{}', ?, 'open', ?, ?), ('watch_vitals', '{}', ?, 'resolved', ?, ?)",
               (at(hours=7), at(hours=1), at(hours=1), at(hours=7), at(hours=1), at(hours=1)))
    assert verdict(db).health_gap is False


def test_missing_health_tables_do_not_break_the_rule():
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    raw.init_schema(conn)
    conn.execute("INSERT INTO device_battery_samples (id,device_id,device_kind,level,charging_state,recorded_at,created_at,received_at) "
                 "VALUES ('w1','watch-1','watch',0.02,'unplugged',?,?,?)", (at(hours=8),) * 3)
    conn.execute("INSERT INTO device_heartbeats (id,device_id,sent_at,permission_status,is_watch_linked,app_version,created_at,received_at) "
                 "VALUES ('h1','phone-1',?,'granted',1,'1',?,?)", (at(minutes=5),) * 3)
    v = derive.evaluate_watches(conn, NOW)[0]
    assert v.likely_dead is True and v.health_gap is None


def test_a_skewed_sample_counts_from_when_it_was_received(db):
    # the watch claims it reported 8 h ago, but the device clock was wrong; the server got it 30 minutes ago
    watch_sample(db, ago={"hours": 8}, received_ago={"minutes": 30}, level=0.05, skew=1)
    phone_heartbeat(db, ago={"minutes": 5})
    assert verdict(db).reason == "reporting"


def test_the_newest_sample_decides_not_the_lowest(db):
    watch_sample(db, ago={"hours": 12}, level=0.03)
    watch_sample(db, ago={"hours": 1}, level=0.50)
    phone_heartbeat(db, ago={"minutes": 5})
    assert verdict(db).reason == "reporting"


def test_each_watch_gets_its_own_verdict(db):
    watch_sample(db, ago={"hours": 8}, level=0.05, device="old-watch")
    watch_sample(db, ago={"minutes": 5}, level=0.80, device="new-watch")
    phone_heartbeat(db, ago={"minutes": 5})
    got = {v.device_id: v.likely_dead for v in derive.evaluate_watches(db, NOW)}
    assert got == {"old-watch": True, "new-watch": False}


@pytest.mark.parametrize("key,value,expect", [
    ("DEAD_WATCH_STALE_HOURS", 10, False),        # 8 h old is no longer stale
    ("DEAD_WATCH_LOW_LEVEL", 0.04, False),        # 5% is no longer low
    ("DEAD_WATCH_PHONE_ACTIVE_MINUTES", 5, False),  # phone last heard 10 min ago
    ("DEAD_WATCH_STALE_HOURS", 4, True),
])
def test_thresholds_come_from_editable_config(db, key, value, expect):
    dead_scenario(db)
    with patch.object(cfg, key, value):
        assert verdict(db).likely_dead is expect


# --- stored state and pushes ---------------------------------------------------------------------------------------

def test_a_dead_verdict_is_stored_and_pushed_once(db):
    dead_scenario(db)
    changes = derive.record_watch_verdicts(db, derive.evaluate_watches(db, NOW), NOW)
    assert [(v.device_id, k) for v, k in changes] == [("watch-1", "dead")]
    row = derived.get_watch_status(db, "watch-1")
    assert (row["likely_dead"], row["reason"], row["since"], row["notified_at"]) == (1, "likely_dead", derive.fmt(NOW), derive.fmt(NOW))
    later = NOW + timedelta(hours=1)
    assert derive.record_watch_verdicts(db, derive.evaluate_watches(db, later), later) == []
    row = derived.get_watch_status(db, "watch-1")
    assert row["since"] == derive.fmt(NOW) and row["evaluated_at"] == derive.fmt(later)       # since does not move


def test_recovery_is_announced_only_if_the_death_was(db):
    dead_scenario(db)
    derive.record_watch_verdicts(db, derive.evaluate_watches(db, NOW), NOW)
    later = NOW + timedelta(hours=2)
    raw.insert_battery(db, raw.BatteryRecord(id=_id(), device_id="watch-1", device_kind="watch", level=0.9,
                                             charging_state="unplugged", recorded_at=derive.fmt(later),
                                             created_at=derive.fmt(later), received_at=derive.fmt(later)))
    phone_heartbeat_at(db, later)
    changes = derive.record_watch_verdicts(db, derive.evaluate_watches(db, later), later)
    assert [k for _, k in changes] == ["recovered"]
    row = derived.get_watch_status(db, "watch-1")
    assert (row["likely_dead"], row["reason"], row["since"]) == (0, "reporting", derive.fmt(later))
    assert derive.record_watch_verdicts(db, derive.evaluate_watches(db, later), later) == []


def test_a_first_not_dead_verdict_pushes_nothing(db):
    watch_sample(db, ago={"minutes": 3}, level=0.8)
    phone_heartbeat(db, ago={"minutes": 1})
    assert derive.record_watch_verdicts(db, derive.evaluate_watches(db, NOW), NOW) == []


def test_dying_again_after_a_recovery_pushes_again(db):
    dead_scenario(db)
    derive.record_watch_verdicts(db, derive.evaluate_watches(db, NOW), NOW)             # dead, pushed
    t1 = NOW + timedelta(hours=1)
    raw.insert_battery(db, raw.BatteryRecord(id=_id(), device_id="watch-1", device_kind="watch", level=0.9,
                                             charging_state="charging", recorded_at=derive.fmt(t1),
                                             created_at=derive.fmt(t1), received_at=derive.fmt(t1)))
    phone_heartbeat_at(db, t1)
    assert [k for _, k in derive.record_watch_verdicts(db, derive.evaluate_watches(db, t1), t1)] == ["recovered"]
    t2 = t1 + timedelta(hours=10)                           # the watch reported 0.9 at t1 and has since gone quiet, low
    raw.insert_battery(db, raw.BatteryRecord(id=_id(), device_id="watch-1", device_kind="watch", level=0.03,
                                             charging_state="unplugged", recorded_at=derive.fmt(t1 + timedelta(minutes=1)),
                                             created_at=derive.fmt(t1), received_at=derive.fmt(t1 + timedelta(minutes=1))))
    phone_heartbeat_at(db, t2)
    assert [k for _, k in derive.record_watch_verdicts(db, derive.evaluate_watches(db, t2), t2)] == ["dead"]


def test_the_message_says_what_to_do_and_leaks_no_ids(db):
    dead_scenario(db)
    text = derive.watch_message(verdict(db), NOW)
    assert "5%" in text and "8 h" in text and "Charge" in text and "watch-1" not in text


# --- the phone heartbeat alert -------------------------------------------------------------------------------------

def test_no_heartbeat_ever_is_not_an_alert(db):
    assert derive.check_phone_heartbeats(db, NOW) == []


def test_a_fresh_heartbeat_is_quiet(db):
    phone_heartbeat(db, ago={"hours": 1})
    assert derive.check_phone_heartbeats(db, NOW) == []


def test_a_missing_heartbeat_alerts_once_then_reminds_then_recovers(db):
    phone_heartbeat(db, ago={"hours": 13})
    first = derive.check_phone_heartbeats(db, NOW)
    assert [(d, a) for d, a, _ in first] == [("phone-1", "down")] and "13 h" in first[0][2]
    assert derive.check_phone_heartbeats(db, NOW + timedelta(hours=1)) == []                # no repeat
    assert derive.check_phone_heartbeats(db, NOW + timedelta(hours=23)) == []
    again = derive.check_phone_heartbeats(db, NOW + timedelta(hours=25))
    assert [a for _, a, _ in again] == ["reminder"]
    back = NOW + timedelta(hours=26)
    phone_heartbeat(db, ago={"hours": -26 + 0})                 # a heartbeat at `back`
    done = derive.check_phone_heartbeats(db, back + timedelta(minutes=1))
    assert [a for _, a, _ in done] == ["recovered"]
    assert derive.check_phone_heartbeats(db, back + timedelta(minutes=2)) == []
    assert derived.get_alert(db, derive.HEARTBEAT_MISSING, "phone-1") is None


def test_the_missing_period_is_editable(db):
    phone_heartbeat(db, ago={"hours": 13})
    with patch.object(cfg, "DEVICE_HEARTBEAT_MISSING_HOURS", 24):
        assert derive.check_phone_heartbeats(db, NOW) == []
    with patch.object(cfg, "DEVICE_HEARTBEAT_MISSING_HOURS", 6):
        assert len(derive.check_phone_heartbeats(db, NOW)) == 1


def test_exactly_at_the_limit_is_not_yet_missing(db):
    phone_heartbeat(db, ago={"hours": 12})
    assert derive.check_phone_heartbeats(db, NOW) == []


def test_a_retired_device_never_alerts_and_its_state_is_cleared(db):
    phone_heartbeat(db, ago={"hours": 13})
    assert len(derive.check_phone_heartbeats(db, NOW)) == 1
    tokens.revoke_token(db, db.token_id)
    assert derive.check_phone_heartbeats(db, NOW + timedelta(hours=30)) == []
    assert derived.get_alert(db, derive.HEARTBEAT_MISSING, "phone-1") is None


def test_the_heartbeat_age_uses_the_server_clock_not_the_devices(db):
    # the device's own clock says it just sent it, but the server received it 20 hours ago
    raw.insert_heartbeat(db, raw.HeartbeatRecord(
        id=_id(), device_id="phone-1", sent_at=at(minutes=1), permission_status="granted", is_watch_linked=True,
        app_version="1", created_at=at(minutes=1), received_at=at(hours=20), token_id=db.token_id, clock_skew=True))
    assert len(derive.check_phone_heartbeats(db, NOW)) == 1


def test_two_phones_are_tracked_separately(db):
    phone_heartbeat(db, ago={"hours": 20}, device="old-phone")
    phone_heartbeat(db, ago={"minutes": 5}, device="new-phone")
    assert [d for d, _, _ in derive.check_phone_heartbeats(db, NOW)] == ["old-phone"]


# --- the job -------------------------------------------------------------------------------------------------------

def test_the_job_pushes_what_changed_and_reports_counts(db):
    dead_scenario(db)
    phone_heartbeat(db, ago={"hours": 20}, device="other-phone")
    warn, push = MagicMock(), MagicMock()
    result = job.run_check(db, NOW, push_warning=warn, push=push)
    assert result == {"watches": 1, "likely_dead": 1, "watch_pushes": 1, "heartbeat_pushes": 1}
    assert warn.call_count == 1 and "looks dead" in warn.call_args[0][0]
    assert push.call_args.kwargs["time_sensitive"] is True and "No heartbeat" in push.call_args.kwargs["body"]
    warn.reset_mock(); push.reset_mock()
    job.run_check(db, NOW + timedelta(minutes=15), push_warning=warn, push=push)      # nothing new to say
    assert warn.call_count == 0 and push.call_count == 0


def test_the_job_on_an_empty_database_is_quiet(db):
    warn, push = MagicMock(), MagicMock()
    assert job.run_check(db, NOW, push_warning=warn, push=push) == {
        "watches": 0, "likely_dead": 0, "watch_pushes": 0, "heartbeat_pushes": 0}
    assert not warn.called and not push.called


def test_the_job_is_registered_scheduled_and_hooked():
    from config.schedules import SCHEDULE_CONFIGS, TICKER_SCHEDULES
    app = REPO / "server" / "app"
    deployments = (app / "deployments.py").read_text()
    assert "from scheduled_tasks.check_device_events import check_device_events_flow" in deployments
    assert '"check-device-events":         check_device_events_flow,' in deployments
    cron = TICKER_SCHEDULES["check-device-events"][0]           # runs from the ticker, not Prefect
    assert cron == "11,26,41,56 * * * *" and all(int(m) % 15 for m in cron.split()[0].split(","))
    assert SCHEDULE_CONFIGS["check-device-events"][0] is None   # manual-only deployment
    assert "run_check_device_events" in (app / "ticker.py").read_text()
    src = (app / "scheduled_tasks" / "check_device_events.py").read_text()
    assert "on_failure=[notify_on_completion], on_crashed=[notify_on_completion]" in src
