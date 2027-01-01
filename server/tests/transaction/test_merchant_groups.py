"""Combined merchants: which payments count under one name."""

from contextlib import ExitStack
from unittest.mock import patch

import pytest

from database.transaction.merchant_groups import MerchantGroupsTable, match

GET_CONN = "database.transaction.merchant_groups.get_conn"


@pytest.fixture
def env(db):
    with ExitStack() as stack:
        stack.enter_context(patch(GET_CONN, side_effect=lambda read_only=False: db))
        groups = MerchantGroupsTable()
        groups.init()
        yield db, groups


def add(db, tx_id, merchant, amount=-5.0, *, source="revolut", internal=0, state="COMPLETED"):
    db.execute(
        "INSERT INTO transactions (id, source, bank, timestamp, amount, currency, amount_gbp, merchant, description, "
        "is_internal, is_interest, state, raw) VALUES (?,?,'Bank','2026-11-01T00:00:00Z',?,'AUD',?,?,'Card payment',?,0,?,'{}')",
        (tx_id, source, amount, amount / 2, merchant, internal, state))
    db.commit()


def members(db):
    return sorted(r[0] for r in db.execute("SELECT id FROM transaction_merchants"))


def seed(db):
    add(db, "1", "Cornershop")
    add(db, "2", "CORNERSHOP 3138 HILL STREET")
    add(db, "3", "Cornershop (Hill Street)")
    add(db, "4", "Cornershop Express")
    add(db, "5", "Bakery")


def test_the_longest_listed_version_decides():
    rules = {"cornershop": (1, False), "cornershop express": (2, False), "cornershop fuel": (1, True)}
    assert match("cornershop hill street", rules)[1:] == (1, False)
    assert match("cornershop express hill street", rules)[1] == 2
    assert match("cornershop fuel hill street", rules)[2] is True
    assert match("cornershopping", rules) is None
    assert match("the cornershop", rules) is None


def test_ticked_versions_count_together_and_the_bank_text_is_untouched(env):
    db, groups = env
    seed(db)
    before = [r["merchant"] for r in db.execute("SELECT merchant FROM transactions ORDER BY id")]
    made = groups.save("Cornershop", ["cornershop", "cornershop hill street"])
    assert made["transactions"] == 3
    assert members(db) == ["1", "2", "3"]
    assert [r["merchant"] for r in db.execute("SELECT merchant FROM transactions ORDER BY id")] == before


def test_a_new_payment_joins_and_a_left_out_version_stays_out(env):
    db, groups = env
    seed(db)
    groups.save("Cornershop", ["cornershop", "cornershop hill street"])
    add(db, "6", "Cornershop (River Road)", -40.0)
    add(db, "7", "Cornershop Express Hill Street")
    groups.assign()
    assert members(db) == ["1", "2", "3", "6"]


def test_versions_show_counts_and_which_group_they_are_in(env):
    db, groups = env
    seed(db)
    add(db, "8", "Cornershop", -9.0, state="REVERTED")
    add(db, "9", "Savings", internal=1)
    made = groups.save("Cornershop", ["cornershop"])
    got = {v["key"]: v for v in groups.versions()["versions"]}
    assert "savings" not in got
    assert got["cornershop"]["count"] == 1 and got["cornershop"]["spent_gbp"] == 2.5
    assert got["cornershop hill street"]["count"] == 2
    assert got["cornershop express"]["group_id"] is None          # offered, not ticked
    assert got["cornershop hill street"]["group_id"] is None      # likewise
    assert got["cornershop"]["group_id"] == made["id"]


def test_editing_renaming_moving_and_uncombining(env):
    db, groups = env
    seed(db)
    first = groups.save("Cornershop", ["cornershop", "cornershop hill street"])
    groups.save("Corner Shop", ["cornershop", "cornershop hill street", "cornershop express"], first["id"])
    assert members(db) == ["1", "2", "3", "4"]
    second = groups.save("Express", ["cornershop express"])
    assert {r["group_id"] for r in db.execute("SELECT group_id FROM transaction_merchants WHERE id = '4'")} == {second["id"]}
    assert groups.remove(first["id"]) is True
    assert members(db) == ["4"]
    groups.save("Bakery", ["cornershop express", "bakery"])        # takes the only version Express had
    assert [g["name"] for g in groups.versions()["groups"]] == ["Bakery"]


def test_saving_is_refused_when_it_cannot_make_sense(env):
    db, groups = env
    seed(db)
    groups.save("Cornershop", ["cornershop"])
    with pytest.raises(ValueError):
        groups.save("CORNERSHOP", ["bakery"])
    with pytest.raises(ValueError):
        groups.save("Empty", [])
    assert groups.save("Gone", ["bakery"], 99) is None
    assert groups.remove(99) is False
