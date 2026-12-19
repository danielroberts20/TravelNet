"""The API-versus-manual reconciliation: pairing, flag types, the diversion hook and the review-queue flags."""

import json
import sqlite3
from datetime import date
from unittest.mock import patch

from banking.reconcile import load_sides, reconcile
from database.transaction import manual as manual_module


def row(i, day, amount, desc="Tesco", cur="GBP", source="revolut", fees=0.0):
    return {"id": i, "source": source, "currency": cur, "timestamp": f"{day}T10:00:00Z", "amount": amount,
            "description": desc, "merchant": None, "fees": fees}


def counts(api, man):
    return reconcile(api, man).counts()


def test_same_amount_and_day_is_a_match_with_no_flag():
    r = reconcile([row("a", "2026-11-01", -4.50)], [row("m", "2026-11-01", -4.50)])
    assert r.matched == 1 and r.flags == []


def test_one_day_apart_still_matches():
    assert counts([row("a", "2026-11-01", -4.5)], [row("m", "2026-11-02", -4.5)])["matched"] == 1


def test_date_mismatch_when_same_amount_but_days_apart():
    c = counts([row("a", "2026-11-01", -4.5)], [row("m", "2026-11-04", -4.5)])
    assert c["date_mismatch"] == 1 and c["matched"] == 0


def test_amount_mismatch_when_merchant_and_date_agree():
    c = counts([row("a", "2026-11-01", -10.00)], [row("m", "2026-11-01", -10.20)])
    assert c["amount_mismatch"] == 1


def test_a_manual_fee_explains_the_gap_so_it_matches():
    assert counts([row("a", "2026-11-01", -10.50)], [row("m", "2026-11-01", -10.00, fees=0.50)])["matched"] == 1


def test_weak_match_needs_a_name_agreement():
    api, man = [row("a", "2026-11-01", -10.00, "Veludo Cafe")], [row("m", "2026-11-04", -10.20, "Veludo Cafe")]
    assert counts(api, man)["weak_match"] == 1
    assert counts([row("a", "2026-11-01", -10.00, "Veludo Cafe")], [row("m", "2026-11-04", -10.20, "Qantas")])["weak_match"] == 0


def test_unpaired_rows_are_missing_on_the_other_side():
    c = counts([row("a", "2026-11-01", -4.5)], [row("m", "2026-12-01", -9.9, "Other")])
    assert c["missing_in_manual"] == 1 and c["missing_in_api"] == 1


def test_opposite_signs_never_pair():
    c = counts([row("a", "2026-11-01", 5.0)], [row("m", "2026-11-01", -5.0)])
    assert c["matched"] == 0 and c["missing_in_manual"] == 1


def test_each_row_pairs_once_best_first():
    api = [row("a1", "2026-11-01", -5.0), row("a2", "2026-11-03", -5.0)]
    man = [row("m1", "2026-11-03", -5.0)]
    r = reconcile(api, man)
    assert r.matched == 1 and [f.type for f in r.flags] == ["missing_in_manual"] and r.flags[0].api["id"] == "a1"


def test_flag_ref_key_is_stable_and_names_the_type():
    f = reconcile([row("a", "2026-11-01", -4.5)], []).flags[0]
    assert f.ref_key == "missing_in_manual|a|revolut|GBP"
    assert f.payload()["api"]["id"] == "a"


# --- database side ------------------------------------------------------------------------------------------------

def test_divert_hook_keeps_a_manual_row_once(db):
    db.execute(manual_module._DDL)
    r = {c: None for c in manual_module._COLUMNS} | {"id": "x", "source": "revolut", "bank": "Revolut",
        "timestamp": "2027-01-02T10:00:00Z", "amount": -3.0, "currency": "GBP", "raw": "{}"}
    cur = db.cursor()
    assert manual_module.add(cur, r) is True
    assert manual_module.add(cur, r) is False
    assert db.execute("SELECT COUNT(*) FROM transactions_manual").fetchone()[0] == 1


def test_load_sides_reads_shadow_staging_and_manual_rows(db):
    from bank_fixtures import account, add_account
    db.execute(manual_module._DDL)
    aid = add_account(db, mode="shadow", bank="Revolut", source_label="revolut")
    base = ("id, source, bank, timestamp, amount, currency, raw")
    db.execute(f"INSERT INTO transactions_staging ({base}, bank_account_id) VALUES ('a','revolut','Revolut','2026-11-01T10:00:00Z',-4.5,'GBP','{{}}',?)", (aid,))
    db.execute(f"INSERT INTO transactions ({base}) VALUES ('m','revolut','Revolut','2026-11-01T10:00:00Z',-4.5,'GBP','{{}}')")
    db.commit()
    api, man = load_sides(db, account(db, aid), "2026-11-01", "2026-11-30")
    assert [r["id"] for r in api] == ["a"] and [r["id"] for r in man] == ["m"]
    assert reconcile(api, man).matched == 1


# --- reconcile_accounts (what the daily flow runs) -----------------------------------------------------------------

def test_reconcile_accounts_flags_up_to_the_newest_manual_row_and_ignores_unlabelled(db):
    from bank_fixtures import add_account
    from banking.reconcile import reconcile_accounts
    from database.review import queue as q

    db.execute(q._DDL)
    base = "id, source, bank, timestamp, amount, currency, raw"
    aid = add_account(db, mode="shadow", bank="Revolut", source_label="revolut", start_date="2026-06-01")
    add_account(db, mode="shadow", external_id="other", currency="USD")          # no source_label: left alone
    db.execute(f"INSERT INTO transactions_staging ({base}, bank_account_id) VALUES ('a1','e','Revolut','2026-06-20T10:00:00Z',-4.5,'GBP','{{}}',?)", (aid,))
    db.execute(f"INSERT INTO transactions_staging ({base}, bank_account_id) VALUES ('a2','e','Revolut','2026-10-30T10:00:00Z',-9,'GBP','{{}}',?)", (aid,))   # after the window
    db.execute(f"INSERT INTO transactions ({base}) VALUES ('m1','revolut','Revolut','2026-06-20T10:00:00Z',-4.5,'GBP','{{}}')")
    db.execute(f"INSERT INTO transactions ({base}) VALUES ('m2','revolut','Revolut','2026-07-01T10:00:00Z',-2.0,'GBP','{{}}')")   # no API twin
    db.execute(f"INSERT INTO transactions ({base}) VALUES ('m3','revolut','Revolut','2026-07-20T10:00:00Z',-1.0,'GBP','{{}}')")   # sets the window edge
    db.commit()
    reports = reconcile_accounts(db, 90)
    assert len(reports) == 1 and reports[0]["account_id"] == aid
    assert reports[0]["matched"] == 1 and reports[0]["api_rows"] == 1
    assert reports[0]["flagged"] == 1                                   # m2 is missing in the API; a2 is outside the window
    assert db.execute("SELECT kind FROM review_queue").fetchone()[0] == "txn_mismatch"
    assert reconcile_accounts(db, 90)[0]["new_flags"] == 0              # the same flag is not raised twice
