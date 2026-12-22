import csv
import hashlib
import io
import json
import logging
from datetime import datetime
from zipfile import ZipFile

from database.cost_of_living.queries import get_col_entry, get_uk_col_index
from database.location.geocoding import get_place_id
from database.transaction.ingest.util import get_closest_lat_lon_by_timestamp, maybe_mark_internal
from database.transaction.states import mark_reversed_holds
from upload.transaction.constants import WISE_SOURCE_MAP
from notifications import send_notification # required for tests
from database.exchange.fx import convert_to_gbp
from database.connection import get_conn, to_iso_str
from banking.cutover import LiveCutover
from config import general
from database.transaction import manual

# Transaction detail types that indicate internal pot-to-pot moves
INTERNAL_DETAIL_TYPES = {"CONVERSION", "MONEY_ADDED"}

# Keywords in description that suggest internal moves
INTERNAL_DESCRIPTION_KEYWORDS = [
    "moved ",       # "Moved 26.97 USD to 🐲 South East Asia"
    "move to ",
    "transfer to pot",
    "transfer from pot",
    "converted "
]

# Detail types / descriptions that indicate interest payments
INTEREST_DETAIL_TYPES = {"ACCRUAL_CHECKOUT", "INTEREST", "INVESTMENT_TRADE_ORDER"}
INTEREST_DESCRIPTION_KEYWORDS = ["interest", "service fee"]

DETAIL_TYPE_MAP = {
    "CARD":           "CARD_PAYMENT",
    "DEPOSIT":        "DEPOSIT",
    "CONVERSION":     "CONVERSION",
    "TRANSFER":       "TRANSFER",
    "ACCRUAL_CHARGE": "ACCRUAL_CHARGE",
    "MONEY_ADDED":    "DEPOSIT",
}

logger = logging.getLogger(__name__)

def _is_internal(detail_type: str, description: str) -> bool:
    """Return True if the transaction represents an internal Wise pot-to-pot move."""
    desc_lower = description.lower()
    if detail_type in INTERNAL_DETAIL_TYPES:
        # CONVERSION can also be a real currency exchange — check description
        if any(kw in desc_lower for kw in INTERNAL_DESCRIPTION_KEYWORDS):
            return True
    return False


def _is_interest(detail_type: str, description: str) -> bool:
    """Return True if the transaction represents interest, fees, or investment activity."""
    if detail_type in INTEREST_DETAIL_TYPES:
        return True
    desc_lower = description.lower()
    return any(kw in desc_lower for kw in INTEREST_DESCRIPTION_KEYWORDS)


def _generate_id(row: dict) -> str:
    """Generate a stable ID from the raw row when no TransferWise ID is present."""
    key = f"{row.get('Date Time', '')}-{row.get('Amount', '')}-{row.get('Currency', '')}-{row.get('Description', '')}"
    return "GENERATED-" + hashlib.sha256(key.encode()).hexdigest()[:16]


def _parse_timestamp(date_time_str: str) -> str:
    """Parse Wise datetime string to ISO8601."""
    # Format: "05-02-2026 08:54:15.466"
    dt = datetime.strptime(date_time_str.strip(), "%d-%m-%Y %H:%M:%S.%f")
    return dt.isoformat()

def _unique_ids(rows: list[dict]) -> list[dict]:
    """A Wise card payment can be booked in two parts that share one TransferWise ID (for example -28.00 on the 14th and
    -6.00 on the 15th). The table is keyed on the id, so the second part was silently dropped. The row with the latest
    timestamp keeps the plain id (what earlier uploads already stored) and each other part gets `<id>#<its timestamp>`."""
    by_id: dict[str, list[dict]] = {}
    for r in rows:
        by_id.setdefault(r["id"], []).append(r)
    for rid, group in by_id.items():
        if len(group) < 2:
            continue
        group.sort(key=lambda r: r["timestamp"], reverse=True)
        for r in group[1:]:
            r["id"] = f"{rid}#{r['timestamp'].replace('-', '').replace(':', '').replace('T', '').split('.')[0]}"
    return rows


def _keep_one_id_per_line(cursor, row: dict) -> None:
    """The plain id goes to the latest part of a payment in *one file*. A later export can hold a newer part (a tip,
    a released hold) than the one already stored under the plain id. A statement line is known by its card id, amount
    and running balance: reuse the id it was stored under, or give a new part an id of its own."""
    base = row["id"].split("#", 1)[0]
    key = (row["source"], row["currency"])
    stored = cursor.execute(
        "SELECT id FROM transactions WHERE source = ? AND currency = ? AND (id = ? OR id LIKE ?) AND amount = ? "
        "AND running_balance IS ? ORDER BY id != ?",
        (*key, base, base + "#%", row["amount"], row["running_balance"], row["id"])).fetchone()
    if stored:
        row["id"] = stored[0]
        return
    taken = cursor.execute("SELECT amount FROM transactions WHERE source = ? AND currency = ? AND id = ?",
                           (*key, row["id"])).fetchone()
    if taken and taken[0] != row["amount"]:
        stamp = row["timestamp"].replace("-", "").replace(":", "").replace("T", "").split(".")[0].rstrip("Z")
        row["id"] = f"{base}#{stamp}"


def parse_wise_csv(csv_text: str, source: str) -> list[dict]:
    """Parse a Wise CSV export into a list of normalised transaction dicts.

    Filters out interest/fee rows (ACCRUAL_CHECKOUT etc.) and maps Wise column
    names to the shared transactions schema.  FX conversion to GBP is performed
    inline at the transaction date.
    """
    reader = csv.DictReader(io.StringIO(csv_text))
    rows = []
    for row in reader:
        detail_type_raw = row.get("Transaction Details Type", "")

        if detail_type_raw in INTEREST_DETAIL_TYPES:
            continue

        description  = row.get("Description") or None
        detail_type  = DETAIL_TYPE_MAP.get(detail_type_raw, detail_type_raw)
        currency     = row.get("Currency", "").strip().upper()
        amount       = float(row.get("Amount") or 0)
        fees_raw     = row.get("Total fees")

        date_time_str = row.get("Date Time", "").strip()
        if not date_time_str:
            logger.warning(f"Row missing Datetime. Skipping... {row}")
            continue

        timestamp = _parse_timestamp(date_time_str)
        tx_date = datetime.fromisoformat(timestamp).date()

        row_dict = {
            "id":                 row.get("TransferWise ID"),
            "source":             source,
            "bank":               "Wise",
            "timestamp":          timestamp,
            "amount":             amount,
            "currency":           currency,
            "amount_gbp":         convert_to_gbp(amount, currency, tx_date),
            "description":        description,
            "payment_reference":  row.get("Payment Reference") or None,
            "payer":              row.get("Payer Name") or None,
            "payee":              row.get("Payee Name") or None,
            "merchant":           row.get("Merchant") or None,
            "fees":               float(fees_raw) if fees_raw else 0.0,
            "transaction_type":   row.get("Transaction Type") or None,
            "transaction_detail": detail_type or None,
            "state":              None,
            "is_internal":        1 if _is_internal(detail_type_raw, description) else 0,
            "is_interest":        1 if detail_type_raw == "ACCRUAL_CHARGE" else 0,
            "running_balance":    float(row.get("Running Balance") or 0) if row.get("Running Balance") else None,
            "raw":                json.dumps(dict(row)),
        }
        cleaned_row_dict = maybe_mark_internal(row_dict)
        rows.append(cleaned_row_dict)
    return _unique_ids(rows)

def insert(zf: ZipFile, csv_filename: str, source: str = "unknown"):
    """Parse a single Wise CSV inside a ZipFile and upsert its transactions.

    :param zf: open ZipFile object from the uploaded .zip.
    :param csv_filename: path within the zip to the target CSV.
    :param source: account identifier key (e.g. '137103728_USD').
    :returns: (results, errors) — list of per-file result dicts and error dicts.
    """
    results = []
    errors = []
    try:
        with zf.open(csv_filename) as f:
            csv_text = f.read().decode("utf-8")

            rows = parse_wise_csv(csv_text, source)

            if not rows:
                results.append({"file": csv_filename, "inserted": 0, "skipped": "empty or all filtered"})
                logger.info(f"No transactions found for Wise-{source} ({WISE_SOURCE_MAP.get(source, "Unknown Source")})")
                return results, errors

            inserted = 0
            upgraded = 0
            skipped = 0

            with get_conn() as conn:
                cursor = conn.cursor()
                cutover = LiveCutover(conn)   # rows a live bank API account already owns are skipped (banking/cutover.py)

                for row in rows:
                    covered = bool(cutover) and cutover.covers(row["source"], row["currency"], datetime.fromisoformat(row["timestamp"]).date())
                    if covered and not general.BANK_DIVERT_MANUAL:
                        skipped += 1
                        continue
                    row["timestamp"] = to_iso_str(row["timestamp"])
                    if covered:      # the API owns this row: keep the statement's copy for the reconciliation only
                        manual.add(cursor, row)
                        skipped += 1
                        continue
                    _keep_one_id_per_line(cursor, row)
                    lat, lon = get_closest_lat_lon_by_timestamp(cursor, row["timestamp"])

                    place_id = get_place_id(lat, lon, conn=conn)
                    
                    cost_of_living = get_col_entry(lat=lat, lon=lon, conn=conn)
                    col_id = cost_of_living["id"] if cost_of_living else None
                    amount_normalised = row["amount_gbp"] * (get_uk_col_index(conn) / cost_of_living["col_index"]) if cost_of_living else None
                    
                    result = cursor.execute(
                        """
                        INSERT OR IGNORE INTO transactions (
                            id, source, bank, timestamp, amount, currency,
                            amount_gbp, description, payment_reference, payer,
                            payee, merchant, fees, transaction_type, transaction_detail,
                            state, is_internal, is_interest, running_balance, raw, place_id,
                            col_id, amount_normalised
                        ) VALUES (
                            :id, :source, :bank, :timestamp, :amount, :currency,
                            :amount_gbp, :description, :payment_reference, :payer,
                            :payee, :merchant, :fees, :transaction_type, :transaction_detail,
                            :state, :is_internal, :is_interest, :running_balance, :raw, :place_id,
                            :col_id, :amount_normalised
                        )
                        """,
                        row | {"place_id": place_id, "amount_normalised": amount_normalised, "col_id": col_id},
                    )
                    if result.rowcount == 1:
                        inserted += 1
                    else:
                        merged = row | {"place_id": place_id, "amount_normalised": amount_normalised, "col_id": col_id}
                        upgrade = cursor.execute(
                            """
                            UPDATE transactions SET
                                state      = :state,
                                amount_gbp = COALESCE(:amount_gbp, amount_gbp),
                                raw        = :raw
                            WHERE id = :id AND currency = :currency AND source = :source
                            AND :state = 'COMPLETED'
                            AND state != 'COMPLETED'
                            """,
                            merged,
                        )
                        if upgrade.rowcount == 1:
                            upgraded += 1
                            logger.info(f"State upgraded to COMPLETED: {merged['id']} ({merged['currency']})")
                        else:
                            skipped += 1

                mark_reversed_holds(conn, [r["id"] for r in rows])
                conn.commit()
            results.append({
                "file": csv_filename,
                "inserted": inserted,
                "upgraded": upgraded,
                "skipped": skipped,
                "parsed": len(rows),
            })
            # .get, not []: an account that is not in WISE_SOURCE_MAP yet must still be ingested without an error. The
            # rows were committed above, so a KeyError here only produced a false ERROR (seen 2026-12-02).
            logger.info(f"Inserting {inserted} transactions from Wise-{source} ({WISE_SOURCE_MAP.get(source, "Unknown Source")})...")
    except Exception as e:
        errors.append({"file": csv_filename, "error": str(e)})
        logger.error(f"Error when processing account {csv_filename}: {str(e)}")
    
    return results, errors
