"""Per-device upload tokens: issue, verify, revoke, last seen, and the CLI (scripts/device_token.py)."""
import hashlib
import io
import sqlite3
from contextlib import redirect_stderr, redirect_stdout
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

import pytest

from database.device_events import tokens
from scripts import device_token

NOW = datetime(2026, 12, 19, 4, 0, tzinfo=timezone.utc)


@pytest.fixture
def db():
    conn = sqlite3.connect(":memory:", check_same_thread=False)
    conn.row_factory = sqlite3.Row
    tokens.init_schema(conn)
    return conn


def test_issue_returns_a_token_that_verifies_and_only_its_hash_is_stored(db):
    token_id, plain = tokens.issue_token(db, "iPhone", ["phone-1"])
    assert plain.startswith(f"tnd_{token_id}_") and len(plain) > 50
    row = db.execute("SELECT * FROM device_tokens").fetchone()
    assert row["token_hash"] == hashlib.sha256(plain.encode()).hexdigest()
    assert plain not in "".join(str(v) for v in tuple(row))
    assert plain.split("_", 2)[2] not in "".join(str(v) for v in tuple(row))
    t = tokens.verify_token(db, plain, NOW)
    assert t and t.token_id == token_id and t.label == "iPhone" and t.scope == "device-events:write"


def test_every_token_is_different(db):
    a, b = tokens.issue_token(db, "a", ["d1"])[1], tokens.issue_token(db, "b", ["d2"])[1]
    assert a != b and tokens.verify_token(db, a) and tokens.verify_token(db, b)


@pytest.mark.parametrize("bad", [None, "", "x", "Bearer x", "tnd_", "tnd_zzzzzzzz_" + "a" * 30,
                                 "tnd_1234abcd_short", "TND_1234abcd_" + "a" * 30])
def test_malformed_tokens_are_refused(db, bad):
    tokens.issue_token(db, "iPhone", ["phone-1"])
    assert tokens.verify_token(db, bad) is None


def test_a_real_id_with_the_wrong_secret_is_refused(db):
    token_id, plain = tokens.issue_token(db, "iPhone", ["phone-1"])
    assert tokens.verify_token(db, f"tnd_{token_id}_" + "B" * 43) is None
    assert tokens.verify_token(db, plain + "x") is None


def test_revoke_stops_the_token_and_is_reported_once(db):
    token_id, plain = tokens.issue_token(db, "iPhone", ["phone-1"])
    assert tokens.is_active(db, token_id)
    assert tokens.revoke_token(db, token_id, NOW) is True
    assert tokens.verify_token(db, plain) is None and not tokens.is_active(db, token_id)
    assert tokens.revoke_token(db, token_id) is False          # already revoked
    assert tokens.revoke_token(db, "00000000") is False        # unknown


def test_revoking_one_token_leaves_the_others(db):
    (ida, a), (_, b) = tokens.issue_token(db, "a", ["d1"]), tokens.issue_token(db, "b", ["d2"])
    tokens.revoke_token(db, ida)
    assert tokens.verify_token(db, a) is None and tokens.verify_token(db, b)


def test_last_seen_is_written_but_not_on_every_request(db):
    token_id, plain = tokens.issue_token(db, "iPhone", ["phone-1"])
    seen = lambda: db.execute("SELECT last_seen_at FROM device_tokens").fetchone()[0]
    assert seen() is None
    tokens.verify_token(db, plain, NOW)
    assert seen() == "2026-12-19T04:00:00Z"
    tokens.verify_token(db, plain, NOW + timedelta(seconds=30))
    assert seen() == "2026-12-19T04:00:00Z"                    # inside the minute: no write
    tokens.verify_token(db, plain, NOW + timedelta(seconds=61))
    assert seen() == "2026-12-19T04:01:01Z"


@pytest.mark.parametrize("label", ["", "   ", "x" * 81])
def test_a_label_is_required(db, label):
    with pytest.raises(ValueError):
        tokens.issue_token(db, label, ["d1"])


# --- the CLI -------------------------------------------------------------------------------------------------------

def run_cli(db, *argv):
    out, err = io.StringIO(), io.StringIO()
    with patch("scripts.device_token.get_conn", lambda: db), redirect_stdout(out), redirect_stderr(err):
        code = device_token.main(list(argv))
    return code, out.getvalue(), err.getvalue()


def test_cli_issue_prints_the_token_once_on_stdout_only(db):
    code, out, err = run_cli(db, "issue", "Dan's iPhone", "--allow", "PHONE-ID", "--allow", "WATCH-ID")
    token = out.strip()
    assert code == 0 and token.startswith("tnd_") and "\n" not in token
    assert token not in err                                     # the explanation on stderr never repeats the secret
    code, out2, err2 = run_cli(db, "list")
    assert token not in out2 + err2 and token.split("_", 2)[2] not in out2 + err2
    assert "Dan's iPhone" in out2 and "active" in out2 and "never" in out2
    assert tokens.verify_token(db, token)


def test_cli_revoke_and_list(db):
    _, out, _ = run_cli(db, "issue", "iPhone", "--allow", "d1")
    token = out.strip()
    token_id = token.split("_")[1]
    code, out, _ = run_cli(db, "revoke", token_id)
    assert code == 0 and "revoked" in out
    assert tokens.verify_token(db, token) is None
    assert run_cli(db, "revoke", token_id)[0] == 1              # already revoked: non-zero exit
    assert run_cli(db, "revoke", "nosuchid")[0] == 1
    assert "revoked 20" in run_cli(db, "list")[1]


def test_cli_list_with_no_tokens(db):
    assert run_cli(db, "list") == (0, "No device tokens.\n", "")


def test_cli_does_not_write_the_token_to_the_log(db, caplog):
    caplog.set_level("DEBUG")
    _, out, _ = run_cli(db, "issue", "iPhone", "--allow", "d1")
    assert out.strip() not in caplog.text


# --- the allowed device ids ----------------------------------------------------------------------------------------

def test_a_token_needs_at_least_one_valid_device_id(db):
    for bad in ([], None, [""], ["  "], ["x" * 129], ["a\nb"], [f"d{i}" for i in range(9)]):
        with pytest.raises(ValueError):
            tokens.issue_token(db, "iPhone", bad)


def test_the_set_is_stored_sorted_and_deduplicated_and_read_back(db):
    _, plain = tokens.issue_token(db, "iPhone", ["watch-1", "phone-1", "phone-1", " phone-1 "])
    assert tokens.verify_token(db, plain).allowed_device_ids == ("phone-1", "watch-1")
    assert tokens.list_tokens(db)[0].allowed_device_ids == ("phone-1", "watch-1")


def test_allow_device_adds_to_a_live_token_only(db):
    token_id, plain = tokens.issue_token(db, "iPhone", ["phone-1"])
    assert tokens.allow_device(db, token_id, "watch-2") and tokens.allow_device(db, token_id, "watch-2")
    assert tokens.verify_token(db, plain).allowed_device_ids == ("phone-1", "watch-2")
    assert tokens.allow_device(db, "00000000", "x") is False
    tokens.revoke_token(db, token_id)
    assert tokens.allow_device(db, token_id, "watch-3") is False


def test_cli_requires_allow_and_can_add_later(db):
    with pytest.raises(SystemExit):
        run_cli(db, "issue", "iPhone")                                  # argparse: --allow is required
    _, out, _ = run_cli(db, "issue", "iPhone", "--allow", "phone-1")
    token_id = out.strip().split("_")[1]
    assert run_cli(db, "allow", token_id, "watch-1")[0] == 0
    assert "phone-1, watch-1" in run_cli(db, "list")[1]
    assert run_cli(db, "allow", "nosuchid", "x")[0] == 1
    assert run_cli(db, "issue", "iPhone", "--allow", "")[0] == 2        # an empty id is refused, nothing printed
