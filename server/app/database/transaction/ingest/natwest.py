"""NatWest statement CSV ingest (Date, Type, Description, Value, Balance, Account Name, Account Number).

The statement has a date but no time and no id, so the row id is a hash of date, amount, description and the running
balance (the balance tells two identical charges on one day apart, and is the same in any overlapping re-export). The
bank's own Type code (POS, DPC, BAC, S/O, D/D, C/L) is kept as the detail, as the bank API does, and a row counts as
internal only when it names the user (SELF_NAMES), as the API rows do. Noon UTC is the time of day, as in the CommBank
ingest and the bank API mapping.

An upload row is skipped when a live bank API account already owns that day (banking/cutover.py), and kept for the
reconciliation only (database/transaction/manual.py).
"""
import csv
import hashlib
import io
import json
import logging
import re
from datetime import datetime, time, timezone

from banking.cutover import LiveCutover
from config import general
from database.connection import get_conn, to_iso_str
from database.cost_of_living.queries import get_col_entry, get_uk_col_index
from database.exchange.fx import convert_to_gbp
from database.location.geocoding import get_place_id
from database.transaction import manual
from database.transaction.ingest.util import get_closest_lat_lon_by_timestamp, maybe_mark_internal, safe_float
from notifications import send_notification

logger = logging.getLogger(__name__)

INTEREST_DESCRIPTION_KEYWORDS = ["interest"]


def clean_description(text: str) -> str:
    """'3175 24NOV26 D , ANTHROPIC* CLAUDE , SUB , DUBLIN 4 IE' -> '3175 24NOV26 D ANTHROPIC* CLAUDE SUB DUBLIN 4 IE'."""
    return re.sub(r"\s+", " ", (text or "").replace(" , ", " ").replace(",", " ")).strip()


def _generate_id(row: dict) -> str:
    key = f"{row.get('Date', '')}-{row.get('Value', '')}-{clean_description(row.get('Description', ''))}-{row.get('Balance', '')}"
    return "NW-" + hashlib.sha256(key.encode()).hexdigest()[:16]


def _timestamp(date_str: str) -> str:
    day = datetime.strptime(date_str.strip(), "%d %b %Y").date()
    return to_iso_str(datetime.combine(day, time(12, 0), tzinfo=timezone.utc))


def parse_natwest_csv(csv_text: str, source: str = "natwest") -> list[dict]:
    """Rows of a NatWest statement as dicts of the shared transactions columns (no place or cost-of-living yet)."""
    rows = []
    for row in csv.DictReader(io.StringIO(csv_text.lstrip("\ufeff"))):
        amount = safe_float(row.get("Value", ""))
        if amount is None or not (row.get("Date") or "").strip():
            logger.warning(f"NatWest row without a date or value. Skipping... {row}")
            continue
        timestamp = _timestamp(row["Date"])
        description = clean_description(row.get("Description", ""))
        rows.append(maybe_mark_internal({
            "id": _generate_id(row),
            "source": source,
            "bank": "Natwest",
            "timestamp": timestamp,
            "amount": amount,
            "currency": "GBP",
            "amount_gbp": amount,
            "description": description,
            "payment_reference": None,
            "payer": None,
            "payee": None,
            "merchant": None,
            "fees": 0.0,
            "transaction_type": "CREDIT" if amount >= 0 else "DEBIT",
            "transaction_detail": (row.get("Type") or "").strip().upper() or None,
            "state": "COMPLETED",
            "is_internal": 0,
            "is_interest": int(any(k in description.lower() for k in INTEREST_DESCRIPTION_KEYWORDS)),
            "running_balance": safe_float(row.get("Balance", "")),
            "raw": json.dumps(dict(row), ensure_ascii=False),
        }))
    return rows


def insert(csv_text: str, source: str = "natwest", before: str | None = None):
    """Parse and upsert a NatWest CSV. Re-uploading the same file is safe. `before` (YYYY-MM-DD) drops rows on or after it.

    :returns: (inserted, skipped, errors) counts.
    """
    inserted = skipped = errors = 0
    rows = parse_natwest_csv(csv_text, source)
    if before:
        rows = [r for r in rows if r["timestamp"][:10] < before]
    logger.info(f"Inserting {len(rows)} transactions from {source}...")
    with get_conn() as conn:
        cursor = conn.cursor()
        cutover = LiveCutover(conn)
        for row in rows:
            try:
                tx_date = datetime.fromisoformat(row["timestamp"].replace("Z", "+00:00")).date()
                covered = bool(cutover) and cutover.covers(source, "GBP", tx_date)
                if covered and not general.BANK_DIVERT_MANUAL:
                    skipped += 1
                    continue
                if covered:      # the API owns this row: keep the statement's copy for the reconciliation only
                    manual.add(cursor, row)
                    skipped += 1
                    continue
                lat, lon = get_closest_lat_lon_by_timestamp(cursor, row["timestamp"])
                place_id = get_place_id(lat, lon, conn=conn)
                col = get_col_entry(lat=lat, lon=lon, conn=conn)
                row |= {"place_id": place_id, "col_id": col["id"] if col else None,
                        "amount_normalised": row["amount_gbp"] * (get_uk_col_index(conn) / col["col_index"]) if col else None}
                cursor.execute(
                    """
                    INSERT OR IGNORE INTO transactions (
                        id, source, bank, timestamp, amount, currency, amount_gbp, description, payment_reference, payer,
                        payee, merchant, fees, transaction_type, transaction_detail, state, is_internal, is_interest,
                        running_balance, raw, place_id, col_id, amount_normalised
                    ) VALUES (:id, :source, :bank, :timestamp, :amount, :currency, :amount_gbp, :description,
                        :payment_reference, :payer, :payee, :merchant, :fees, :transaction_type, :transaction_detail,
                        :state, :is_internal, :is_interest, :running_balance, :raw, :place_id, :col_id, :amount_normalised)
                    """,
                    row,
                )
                if cursor.rowcount == 1:
                    inserted += 1
                else:
                    skipped += 1
            except Exception as e:
                logger.error(f"Error when processing NatWest row {row.get('id')}: {e}")
                errors += 1
        conn.commit()
    send_notification(title="NatWest", body=f"💷 {len(rows)} rows received | {inserted} inserted | {skipped} skipped",
                      time_sensitive=False)
    return inserted, skipped, errors
