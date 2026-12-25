"""
ingest_revolut.py — Normalise and ingest a Revolut CSV export into TravelNet transactions table.

Usage:
    python ingest_revolut.py --db /path/to/travelnet.db --file account-statement.csv

Revolut exports all currencies in a single file. The source label is always 'revolut'.
"""

import argparse
import csv
import hashlib
import io
import json
from datetime import datetime, timezone
import logging
from database.cost_of_living.queries import get_col_entry, get_uk_col_index
from database.location.geocoding import get_place_id
from notifications import send_notification # required for tests
from database.exchange.fx import convert_to_gbp
from database.connection import get_conn, to_iso_str
from database.transaction.ingest.export_zone import phone_timezone, to_utc
from database.transaction.ingest.util import get_closest_lat_lon_by_timestamp, maybe_mark_internal, safe_float
from banking.cutover import LiveCutover
from config import general
from database.transaction import manual

logger = logging.getLogger(__name__)

# Revolut Type values that represent internal moves (between own Revolut accounts/vaults)
INTERNAL_TYPES = {"EXCHANGE"}
INTERNAL_DESCRIPTION_KEYWORDS = [
    "to savings",
    "from savings",
    "converted to",
    "converted from",
    "to vault",
    "from vault",
    "to pocket",
    "from pocket",
    "pocket withdrawal",  # Revolut pocket close
    "closing transaction", # Revolut pocket close artefact
]

INTEREST_DESCRIPTION_KEYWORDS = ["interest", "cashback"]


def _is_internal(tx_type: str, description: str) -> bool:
    """Return True if the transaction represents an internal Revolut pot/vault move."""
    if tx_type.upper() in INTERNAL_TYPES:
        return True
    desc_lower = description.lower()
    return any(kw in desc_lower for kw in INTERNAL_DESCRIPTION_KEYWORDS)


def _is_interest(description: str) -> bool:
    """Return True if the transaction description indicates interest or cashback."""
    desc_lower = description.lower()
    return any(kw in desc_lower for kw in INTEREST_DESCRIPTION_KEYWORDS)


def _map_detail_type(tx_type: str) -> str:
    """Map Revolut's Type column to a normalised transaction_detail value."""
    mapping = {
        "CARD PAYMENT": "CARD_PAYMENT",
        "ATM": "ATM",
        "TRANSFER": "TRANSFER",
        "EXCHANGE": "EXCHANGE",
        "TOPUP": "TOPUP",
        "REFUND": "REFUND",
        "REWARD": "REWARD",
        "CASHBACK": "CASHBACK",
    }
    return mapping.get(tx_type.upper(), tx_type.upper())


def _generate_id(row: dict) -> str:
    """Revolut has no transaction ID — generate a stable hash from key fields."""
    key = f"{row.get('Started Date', '')}-{row.get('Amount', '')}-{row.get('Currency', '')}-{row.get('Description', '')}"
    return "REV-" + hashlib.sha256(key.encode()).hexdigest()[:16]


def _parse_timestamp(dt_str: str) -> str:
    """Parse Revolut datetime string to ISO8601. Format: '2026-02-28 11:56:12'"""
    dt = datetime.strptime(dt_str.strip(), "%Y-%m-%d %H:%M:%S")
    return dt.isoformat()


def _seen_in_another_timezone(cursor, txn: dict, file_ids: set) -> bool:
    """Revolut writes local time and the id hashes it, so a line exported again after a timezone change gets a new id.
    The same line keeps its amount, description, state and balance. Converted to UTC it lands on the same moment; a row
    stored before the conversion is a whole number of quarter hours away."""
    if txn["running_balance"] is None and txn["state"] != "REVERTED":
        return False
    others = cursor.execute(
        "SELECT id, timestamp FROM transactions WHERE source = ? AND currency = ? AND amount = ? AND description = ? "
        "AND running_balance IS ? AND state IS ?",
        (txn["source"], txn["currency"], txn["amount"], txn["description"], txn["running_balance"], txn["state"]),
    ).fetchall()
    when = datetime.fromisoformat(txn["timestamp"])
    for other_id, other_time in others:
        gap = abs((datetime.fromisoformat(other_time) - when).total_seconds())
        if other_id not in file_ids and 0 <= gap <= 26 * 3600 and gap % 900 == 0:
            return True
    return False


def insert(csv_text: str, source: str = "revolut", exported_at: datetime | None = None):
    """Parse and upsert all rows from a Revolut CSV export.

    Re-uploading the same file is safe — duplicates are silently skipped.
    A pending transaction will be upgraded to COMPLETED if a later export
    contains a completed version of the same composite ID.

    Times are converted to UTC from the timezone the phone was in at ``exported_at`` (now, for a fresh upload).

    :returns: (inserted, upgraded, skipped, errors) counts.
    """
    inserted = 0
    upgraded = 0
    skipped = 0
    errors = 0

    reader = csv.DictReader(io.StringIO(csv_text))
    rows = list(reader)

    logger.info(f"Inserting {len(rows)} transactions from {source}...")
    file_ids = {_generate_id(r) for r in rows}

    with get_conn() as conn:
        cursor = conn.cursor()
        cutover = LiveCutover(conn)   # rows a live bank API account already owns are skipped (banking/cutover.py)
        zone = phone_timezone(conn, exported_at or datetime.now(timezone.utc))
        logger.info(f"Statement times are read as {zone.key}")
        for row in rows:
            try:
                started_str = row.get("Started Date", "").strip()
                if not started_str:
                    logger.warning(f"Row missing Started Date. Skipping... {row}")
                    skipped += 1
                    continue

                # Use Started Date as canonical timestamp (when the user initiated the transaction)
                local = _parse_timestamp(started_str)
                timestamp = to_utc(local, zone)
                tx_date = datetime.fromisoformat(local).date()      # the date the statement shows, for the exchange rate

                tx_id = _generate_id(row)

                amount = safe_float(row.get("Amount", ""))
                if amount is None:
                    logger.warning(f"Row missing amount. Skipping... {row}")
                    skipped += 1
                    continue

                currency = row.get("Currency", "").strip().upper()
                covered = bool(cutover) and cutover.covers(source, currency, datetime.fromisoformat(timestamp).date())
                if covered and not general.BANK_DIVERT_MANUAL:
                    skipped += 1
                    continue
                description = row.get("Description", "").strip()
                tx_type = row.get("Type", "").strip()
                state = row.get("State", "").strip().upper() or None
                fees = safe_float(row.get("Fee", "0")) or 0.0
                running_balance = safe_float(row.get("Balance", ""))

                detail_type = _map_detail_type(tx_type)
                transaction_type = "CREDIT" if amount >= 0 else "DEBIT"

                internal = 1 if _is_internal(tx_type, description) else 0
                interest = 1 if _is_interest(description) else 0

                amount_gbp = convert_to_gbp( amount, currency, tx_date)

                raw_json = json.dumps(dict(row), ensure_ascii=False)

                lat, lon = get_closest_lat_lon_by_timestamp(cursor, timestamp)
                place_id = get_place_id(lat, lon, conn=conn)

                cost_of_living = get_col_entry(lat=lat, lon=lon, conn=conn)
                col_id = cost_of_living["id"] if cost_of_living else None
                amount_normalised = amount_gbp * (get_uk_col_index(conn) / cost_of_living["col_index"]) if cost_of_living else None

                txn_dict = {
                    "id": tx_id,
                    "source": source,
                    "bank": "Revolut",
                    "timestamp": timestamp,
                    "amount": amount,
                    "currency": currency,
                    "amount_gbp": amount_gbp,
                    "description": description,
                    "payment_reference": None,
                    "payer": None,
                    "payee": None,
                    "merchant": None,
                    "fees": fees,
                    "transaction_type": transaction_type,
                    "transaction_detail": detail_type,
                    "state": state,
                    "is_internal": internal,
                    "is_interest": interest,
                    "running_balance": running_balance,
                    "raw": raw_json,
                    "place_id": place_id,
                    "col_id": col_id,
                    "amount_normalised": amount_normalised,
                }
                cleaned_txn_dict = maybe_mark_internal(txn_dict)
                if covered:      # the API owns this row: keep the statement's copy for the reconciliation only
                    manual.add(cursor, cleaned_txn_dict)
                    skipped += 1
                    continue
                if _seen_in_another_timezone(cursor, cleaned_txn_dict, file_ids):
                    skipped += 1
                    logger.info(f"Same line already stored under another timezone. Skipping... {tx_id} ({currency})")
                    continue
                cursor.execute(
                    """
                    INSERT OR IGNORE INTO transactions (
                        id, source, bank, timestamp, amount, currency, amount_gbp,
                        description, payment_reference, payer, payee, merchant,
                        fees, transaction_type, transaction_detail, state,
                        is_internal, is_interest, running_balance, raw, place_id,
                        col_id, amount_normalised
                    ) VALUES (:id, :source, :bank, :timestamp,
                        :amount, :currency, :amount_gbp, :description,
                        :payment_reference, :payer, :payee, :merchant,
                        :fees, :transaction_type, :transaction_detail,
                        :state, :is_internal, :is_interest, :running_balance,
                        :raw, :place_id, :col_id, :amount_normalised)
                    """,
                    cleaned_txn_dict,
                )
                if cursor.rowcount == 1:
                    inserted += 1
                else:
                    # Row already exists — attempt state upgrade if incoming is COMPLETED
                    cursor.execute(
                        """
                        UPDATE transactions SET
                            state      = :state,
                            amount_gbp = COALESCE(:amount_gbp, amount_gbp),
                            raw        = :raw
                        WHERE id = :id AND currency = :currency AND source = :source
                        AND :state = 'COMPLETED'
                        AND state != 'COMPLETED'
                        """,
                        cleaned_txn_dict,
                    )
                    if cursor.rowcount == 1:
                        upgraded += 1
                        logger.info(f"State upgraded to COMPLETED: {tx_id} ({currency}) ({description[:40]})")
                    else:
                        skipped += 1
                        logger.info(f"Duplicate transaction. Skipping... {tx_id} ({currency}) ({description[:40]})")

            except Exception as e:
                logger.error(f"Error when processing transaction {row}: {str(e)}")
                errors += 1

        conn.commit()
        
    send_notification(
        title="Revolut",
        body=f"💵 {len(rows)} rows received | {inserted} inserted | {upgraded} upgraded | {skipped} skipped",
        time_sensitive=False,
    )

    return inserted, upgraded, skipped, errors
