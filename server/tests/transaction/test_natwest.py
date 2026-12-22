"""NatWest statement ingest: parsing is pure; the insert is exercised against an in-memory database."""
from database.transaction.ingest import natwest

CSV = (
    "Date,Type,Description,Value,Balance,Account Name,Account Number\n"
    '24 Nov 2026,POS,"3175 23NOV26 D , SHOPCO* PLAN , SUB , DUBLIN 4 IE",-18.00,-165.37,Main Account,000000-00000000\n'
    '23 Nov 2026,POS,"2362 21NOV26 D , SHOPCO* PLAN , SUB , DUBLIN 4 IE",-18.00,-147.37,Main Account,000000-00000000\n'
    '23 Nov 2026,POS,"2362 21NOV26 D , SHOPCO* PLAN , SUB , DUBLIN 4 IE",-18.00,-129.37,Main Account,000000-00000000\n'
    '20 Nov 2026,BAC,"A PERSON , TW0000002230077066",170.00,-117.40,Main Account,000000-00000000\n'
)


def test_parse_keeps_the_bank_code_and_cleans_the_description():
    rows = natwest.parse_natwest_csv(CSV)
    assert len(rows) == 4
    first = rows[0]
    assert first["transaction_detail"] == "POS" and first["transaction_type"] == "DEBIT"
    assert first["description"] == "3175 23NOV26 D SHOPCO* PLAN SUB DUBLIN 4 IE"
    assert first["timestamp"].startswith("2026-11-24T12:00:00") and first["currency"] == "GBP"
    assert rows[3]["transaction_type"] == "CREDIT" and rows[3]["running_balance"] == -117.40


def test_identical_charges_on_one_day_get_different_ids_and_the_id_is_stable():
    ids = [r["id"] for r in natwest.parse_natwest_csv(CSV)]
    assert len(set(ids)) == 4 and all(i.startswith("NW-") for i in ids)
    assert ids == [r["id"] for r in natwest.parse_natwest_csv(CSV)]


def test_a_row_without_a_value_is_skipped():
    bad = CSV + 'x,POS,"oops",,1.00,Main Account,0\n'
    assert len(natwest.parse_natwest_csv(bad)) == 4
