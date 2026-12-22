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
    from bank_fixtures import add_account, queue_tables
    from banking.reconcile import reconcile_accounts

    queue_tables(db)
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


# --- the bank's own id (Wise) and the extra Endute fields ---------------------------------------------------------

def wise_api(i, key, amount, cur="USD", day="2026-06-12", upstream=None):
    return row(i, day, amount, cur=cur, source="endute_7") | {"upstream_id": upstream or f"137103728.{key}.1781308511010"}


def test_statement_id_reads_the_middle_of_a_wise_id():
    from banking.reconcile import statement_id
    assert statement_id({"upstream_id": "137103728.CARD-3915889892.1781308511010"}) == "CARD-3915889892"
    assert statement_id({"raw": '{"upstream_transaction_id": "137103728.FEE-CARD-1.17"}'}) == "FEE-CARD-1"
    assert statement_id({"upstream_id": "6aea715b-3dae-ac33-a0b7-03ff87be4d5d"}) is None
    assert statement_id({}) is None


def test_wise_rows_pair_on_the_statement_id_across_currencies_without_a_flag():
    api = [wise_api("a", "CARD-1", -259.94, cur="USD")]
    man = [row("CARD-1", "2026-06-13", -2.65, cur="GBP", source="137103719_GBP", desc="Card transaction")]
    r = reconcile(api, man)
    assert r.matched == 1 and r.matched_by_id == 1 and r.flags == []


def test_same_currency_id_match_with_a_different_amount_is_an_amount_mismatch():
    api = [wise_api("a", "CARD-2", -28.0)]
    man = [row("CARD-2", "2026-06-12", -6.0, cur="USD", source="137103728_USD")]
    r = reconcile(api, man)
    assert [f.type for f in r.flags] == ["amount_mismatch"] and r.matched == 0


def test_a_wise_fee_row_is_matched_to_its_parent_payment():
    api = [wise_api("f", "FEE-CARD-3", -0.5)]
    man = [row("CARD-3", "2026-06-12", -10.0, cur="USD", source="137103728_USD")]
    r = reconcile(api, man)
    assert r.matched_by_id == 1 and [f.type for f in r.flags] == ["missing_in_api"]    # only the parent row is left over


def test_endute_fields_reach_the_row_and_the_bank_code_sets_the_detail(db):
    from datetime import date
    from banking.mapping import to_row
    from banking.models import ProviderTransaction

    tx = ProviderTransaction(
        external_id="e1", booking_date=date(2026, 6, 12), transaction_date=date(2026, 6, 12), amount=-8.5, currency="USD",
        description="Card transaction of 10.00 USD", provider_code="CARD", value_date=date(2026, 6, 13),
        entry_reference="137103728.CARD-1.1", upstream_id="137103728.CARD-1.1", provider_category="Food",
        provider_confidence=0.7, brand_domain="x.com", raw={"id": "e1"})
    with patch("banking.mapping.get_closest_lat_lon_by_timestamp", return_value=(None, None)), \
         patch("banking.mapping.get_nearest_lat_lon_within_hours", return_value=(None, None)), \
         patch("banking.mapping.get_place_id", return_value=None), patch("banking.mapping.get_col_entry", return_value=None), \
         patch("banking.mapping.convert_to_gbp", return_value=-6.3):
        out = to_row(tx, {"id": 7, "bank": "Wise", "institution": "Wise", "currency": "USD"}, "endute", "END", db)
    assert out["transaction_detail"] == "CARD_PAYMENT"            # Wise's own CARD, in the upload's vocabulary
    assert (out["bank_code"], out["booking_date"], out["value_date"]) == ("CARD", "2026-06-12", "2026-06-13")
    assert (out["upstream_id"], out["provider_category"], out["brand_domain"]) == ("137103728.CARD-1.1", "Food", "x.com")


def test_two_parts_of_one_wise_payment_pair_with_the_two_api_parts():
    api = [wise_api("a1", "CARD-9", -28.0, day="2026-08-14"), wise_api("a2", "CARD-9", -6.0, day="2026-08-15")]
    man = [row("CARD-9", "2026-08-15", -6.0, cur="USD", source="137103728_USD"),
           row("CARD-9#20260814090000", "2026-08-14", -28.0, cur="USD", source="137103728_USD")]
    r = reconcile(api, man)
    assert r.matched == 2 and r.flags == []


def test_stale_open_items_close_when_their_row_is_in_the_window_and_no_longer_flagged(db):
    from bank_fixtures import queue_tables
    from banking.reconcile import Result, close_stale

    queue_tables(db)
    db.execute("INSERT INTO review_queue (domain, kind, ref_key, title, payload, status, created_at) VALUES "
               "('finance','txn_mismatch','missing_in_manual|A1|endute_7|USD','t','{}','open','2026-12-01T00:00:00Z'),"
               "('finance','txn_mismatch','missing_in_manual|OLD|endute_7|USD','t','{}','open','2026-12-01T00:00:00Z')")
    api = [{"id": "A1", "source": "endute_7", "currency": "USD"}]
    assert close_stale(db, Result(), api, []) == 1                      # A1 is in the window and no longer flagged
    states = dict(db.execute("SELECT substr(ref_key, 19, 3), status FROM review_queue").fetchall())
    assert states == {"A1|": "resolved", "OLD": "open"}                 # OLD is outside the window: left alone


def test_wise_fee_and_interest_rows_have_no_statement_line_and_are_not_flagged():
    api = [wise_api("f1", "FEE-1", -0.1, desc="Wise Charges for: TRANSFER-1") if False else
           row("f1", "2026-08-01", -0.10, desc="Wise Charges for: TRANSFER-1", source="endute_7") | {"upstream_id": "1.FEE-9.1"},
           row("i1", "2026-08-02", 0.04, desc="Interest payment", source="endute_7")]
    r = reconcile(api, [])
    assert r.flags == []


def test_a_conversion_differing_by_its_fee_matches():
    api = [row("c1", "2026-08-01", -333.98, desc="Converted 333.98 AUD to 190.00 GBP", cur="AUD", source="endute_8")]
    man = [row("c2", "2026-08-01", -336.0, desc="Converted 336.00 AUD to 190.00 GBP", cur="AUD", source="137103780_AUD")]
    r = reconcile(api, man)
    assert r.matched == 1 and r.flags == []


def transfer(i, day, amount, desc, payer=None):
    r = row(i, day, amount, desc)
    if payer:
        r["raw"] = json.dumps({"counterparty": payer})
    return r


def test_the_same_amount_from_a_different_person_is_not_a_pair():
    c = counts([transfer("a", "2026-11-03", 30.0, "From Robin H", "ROBIN HALE")],
               [transfer("m", "2026-11-01", 30.0, "Transfer from SAM PRIOR")])
    assert c["date_mismatch"] == 0 and c["missing_in_manual"] == 1 and c["missing_in_api"] == 1


def test_equal_shares_pair_by_name_not_by_the_closest_date():
    api = [transfer("a1", "2026-11-02", 30.0, "From Robin H", "ROBIN HALE"),
           transfer("a2", "2026-11-03", 30.0, "From Sam P", "SAM PRIOR")]
    man = [transfer("m1", "2026-11-01", 30.0, "Transfer from ROBIN JAMES HALE"),
           transfer("m2", "2026-11-02", 30.0, "Transfer from MR SAM PRIOR")]
    r = reconcile(api, man)
    assert r.matched == 2 and r.flags == []


def test_names_agree_across_initials_accents_and_suffixes():
    for api_desc, man_desc in (("From Ana  L", "Transfer from ANA MARIA LOPEZ"),
                               ("Payment from Zoë Hale", "Transfer from MISS ZOE HALE"),
                               ("Sent money to Sam Prior (fee: 0.10 GBP)", "To Sam Prior"),
                               ("Received money from HALE R with reference X1", "Received money from Robin Hale")):
        c = counts([transfer("a", "2026-11-01", 5.0, api_desc)], [transfer("m", "2026-11-01", 5.0, man_desc)])
        assert c["matched"] == 1, api_desc
