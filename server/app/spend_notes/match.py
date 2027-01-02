"""
spend_notes/match.py
~~~~~~~~~~~~~~~~~~~~
Pair each pending spend note with the bank transaction it describes.

A note usually arrives before the bank feed has the transaction, so this runs again and again: right after a note is
stored, and at the end of every bank sync. A note is tried until it matches, turns out ambiguous, or expires.

Rules (the note's `bank` must equal the transaction's bank, case-insensitively):
  - A parsed note matches a spend (negative amount, not internal; a 'credit' note, money in, matches a positive one) of the same amount and currency within
    SPEND_NOTE_MATCH_HOURS of when the note was made. A statement row that has only a date (CommBank, noon UTC) gets a
    wider window. Wise card spends are several rows with one id (one per currency balance that paid): the note's amount is
    the card total, read from the row description "Card transaction of 9.80 AUD", and all legs pair as one purchase.
  - One candidate pairs. Several: the clearly nearest in time pairs (real timestamps only), otherwise the note is
    'ambiguous' and goes to the review queue (kind ambiguous_spend_note) for the owner to settle.
  - An unparsed note (a notification format the parser does not know) pairs only if exactly one spend by that bank falls
    within two hours of it.
  - Both `transactions` and, until a bank is cut over to its API, `transactions_staging` are searched (`transactions` first).
  - A transaction takes one note. A note older than SPEND_NOTE_EXPIRE_DAYS with no match is 'expired' (kept), but only once that bank's feed has
    moved past the note's window: a bank whose rows stop earlier (a monthly statement not uploaded yet) keeps its notes waiting.
The pairing is recorded on the note (matched_tx_*); transactions and their annotations are not changed.
"""
from __future__ import annotations

import json
import logging
import re
import sqlite3
from datetime import datetime, timedelta, timezone
from typing import Optional

import config.general as cfg
from database.review.queue import table as review_queue
from database.transaction.states import moved_money

logger = logging.getLogger(__name__)

BANKS = {"commbank": "commbank", "wise": "wise", "revolut": "revolut"}
_WISE_CARD = re.compile(r"Card transaction of ([\d,]+(?:\.\d+)?) ([A-Z]{3})")
DATE_ONLY_EXTRA_HOURS = 24          # a date-only row (noon UTC) may be a day either side of the note
NEAREST_MAX_MIN = 30                # the nearest of several wins only if it is within this many minutes...
NEAREST_MARGIN_H = 2                # ...and the next one is at least this many hours further away
UNPARSED_WINDOW_H = 2
_FMT = "%Y-%m-%dT%H:%M:%SZ"


def _utc(s: str) -> datetime:
    return datetime.strptime(s, _FMT).replace(tzinfo=timezone.utc)


def _iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime(_FMT)


def _date_only(row) -> bool:
    return row["timestamp"].endswith("T12:00:00Z")      # statement rows and bank-API rows carry only a date


def _cur(conn):
    cur = conn.cursor()
    cur.row_factory = sqlite3.Row
    return cur


def _taken_sql(table: str) -> str:
    # a purchase takes one note. The legs of one Wise card spend may share an id or not (the bank feed gives each its own):
    # then they are the rows with the same real time and description.
    paired = "SELECT 1 FROM spend_notes n {join}WHERE n.status = 'matched' AND n.deleted_at IS NULL AND "
    return ("NOT EXISTS (" + paired.format(join="") + "n.matched_tx_id = t.id) AND NOT EXISTS ("
            + paired.format(join=f"JOIN {table} s ON s.id = n.matched_tx_id ")
            + "lower(t.bank) = 'wise' AND lower(s.bank) = 'wise' AND t.description LIKE 'Card transaction of %' "
              "AND t.timestamp NOT LIKE '%T12:00:00Z' AND s.timestamp = t.timestamp AND s.description = t.description)")


def _group_key(row, wise_card: bool) -> str:
    if not wise_card:
        return f'{row["id"]}|{row["source"]}|{row["currency"]}'
    return row["id"] if _date_only(row) else f'{row["timestamp"]}|{row["description"]}'


def _spends(conn, bank: str, lo: datetime, hi: datetime, table: str = "transactions", credit: bool = False) -> list:
    return _cur(conn).execute(
        f"SELECT t.id, t.source, t.bank, t.timestamp, t.amount, t.currency, t.description FROM {table} t "
        f"WHERE lower(t.bank) = ? AND t.timestamp BETWEEN ? AND ? AND t.amount {'>' if credit else '<'} 0 AND COALESCE(t.is_internal, 0) = 0 AND {moved_money('t')} "
        f"AND {_taken_sql(table)} ORDER BY t.timestamp", (bank, _iso(lo), _iso(hi))).fetchall()


def _close(a: float, b: float) -> bool:
    return abs(a - b) <= 0.005


def _candidates(conn, note, hours: float, table: str = "transactions") -> list[list]:
    """Groups of transaction rows that could be this note's purchase (a group is the legs of one Wise card spend)."""
    noted = _utc(note["noted_at"])
    span = timedelta(hours=hours + DATE_ONLY_EXTRA_HOURS)
    groups: dict[str, list] = {}
    credit = note["direction"] == "credit"
    for row in _spends(conn, note["bank"], noted - span, noted + span, table, credit):
        gap = abs((_utc(row["timestamp"]) - noted).total_seconds()) / 3600
        if gap > hours + (DATE_ONLY_EXTRA_HOURS if _date_only(row) else 0):
            continue
        m = _WISE_CARD.search(row["description"] or "") if note["bank"] == "wise" else None
        if m:
            ok = _close(float(m.group(1).replace(",", "")), note["amount"]) and m.group(2) == note["currency"]
        else:
            ok = _close(abs(row["amount"]), note["amount"]) and row["currency"] == note["currency"]
        if ok:
            groups.setdefault(_group_key(row, bool(m)), []).append(row)
    return list(groups.values())


def _gap_s(group, noted: datetime) -> float:
    return min(abs((_utc(r["timestamp"]) - noted).total_seconds()) for r in group)


def _pick(groups: list[list], noted: datetime) -> Optional[list]:
    if len(groups) == 1:
        return groups[0]
    if any(_date_only(r) for g in groups for r in g):
        return None
    ranked = sorted(groups, key=lambda g: _gap_s(g, noted))
    if _gap_s(ranked[0], noted) <= NEAREST_MAX_MIN * 60 and \
            _gap_s(ranked[1], noted) - _gap_s(ranked[0], noted) >= NEAREST_MARGIN_H * 3600:
        return ranked[0]
    return None


def _primary(group, note):
    """The leg to record: the main one. A card spend paid from two balances has a large leg and a leftover one (0.01 USD
    and 57.76 AUD), and the leftover may be the one in the note's currency."""
    return max(group, key=lambda r: abs(r["amount"]))


def _feed_edge(conn, tables: list[str], bank: str) -> Optional[datetime]:
    """The newest transaction timestamp we have for `bank` in any searched table, or None. A note can only be called
    unmatched once the feed has moved past it: a CommBank statement arrives a month later, so its notes must wait."""
    edge = None
    for t in tables:
        row = conn.execute(f"SELECT MAX(timestamp) FROM {t} WHERE lower(bank) = ?", (bank,)).fetchone()
        if row and row[0]:
            ts = _utc(row[0])
            edge = ts if edge is None or ts > edge else edge
    return edge


def _set_matched(conn, note_id: str, row, method: str, now: str, table: str) -> None:
    conn.execute("UPDATE spend_notes SET status='matched', matched_tx_id=?, matched_tx_source=?, matched_tx_currency=?, "
                 "match_method=?, matched_at=?, matched_table=? WHERE id=?",
                 (row["id"], row["source"], row["currency"], method, now, table, note_id))


def _tables(conn) -> list[str]:
    """`transactions` first, then the shadow-mode bank-API table when it exists: a bank feed that has not been cut over yet
    still shows the purchase, and the real table wins when both have it."""
    have = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
    return [t for t in ("transactions", "transactions_staging") if t in have]


def promote_staged(conn, now: datetime) -> int:
    """Move pairings from the shadow bank-feed table to the listed transaction, once `transactions` has it: the same id, or
    one clear match on bank, amount and time. Only `transactions` rows are shown beside notes."""
    if "transactions" not in _tables(conn):
        return 0
    hours, moved = float(cfg.SPEND_NOTE_MATCH_HOURS), 0
    notes = _cur(conn).execute("SELECT * FROM spend_notes WHERE status = 'matched' AND matched_table = 'transactions_staging' "
                               "AND deleted_at IS NULL ORDER BY noted_at").fetchall()
    for note in notes:
        if conn.execute("SELECT 1 FROM transactions WHERE id = ?", (note["matched_tx_id"],)).fetchone():
            conn.execute("UPDATE spend_notes SET matched_table = 'transactions' WHERE id = ?", (note["id"],))
            moved += 1
        elif note["parse_status"] == "parsed" and note["bank"] in BANKS:
            groups = _candidates(conn, note, hours)
            picked = _pick(groups, _utc(note["noted_at"])) if groups else None
            if picked is not None:
                _set_matched(conn, note["id"], _primary(picked, note), note["match_method"], _iso(now), "transactions")
                moved += 1
    return moved


def match_pending(conn, now: Optional[datetime] = None) -> dict:
    """Try every pending note. Returns counts. The caller commits."""
    now = now or datetime.now(timezone.utc)
    out = {"matched": 0, "ambiguous": 0, "expired": 0, "waiting": 0}
    hours = float(cfg.SPEND_NOTE_MATCH_HOURS)
    expire = now - timedelta(days=float(cfg.SPEND_NOTE_EXPIRE_DAYS))
    tables = _tables(conn)
    if moved := promote_staged(conn, now):
        logger.info("spend-notes: %d pairing(s) moved to the listed transaction", moved)
    notes = _cur(conn).execute("SELECT * FROM spend_notes WHERE status = 'pending' AND deleted_at IS NULL AND parse_status IN ('parsed','unparsed') "
                               "ORDER BY noted_at").fetchall()
    for note in notes:
        if note["bank"] not in BANKS:
            out["waiting"] += 1
            continue
        noted = _utc(note["noted_at"])
        groups, table = [], "transactions"
        for table in tables:
            if note["parse_status"] == "parsed":
                groups = _candidates(conn, note, hours, table)
                method = "amount"
            else:
                rows = _spends(conn, note["bank"], noted - timedelta(hours=UNPARSED_WINDOW_H),
                               noted + timedelta(hours=UNPARSED_WINDOW_H), table)
                groups = [[r] for r in rows if not _date_only(r)]
                method = "time_only"
                if len(groups) > 1:
                    groups = []                  # no amount to tell them apart: wait, do not raise review noise
            if groups:
                break
        picked = _pick(groups, noted) if groups else None
        if groups and picked is not None:
            _set_matched(conn, note["id"], _primary(picked, note), method, _iso(now), table)
            out["matched"] += 1
        elif len(groups) > 1 and note["parse_status"] == "parsed":
            conn.execute("UPDATE spend_notes SET status='ambiguous' WHERE id=?", (note["id"],))
            item_id = review_queue.add("finance", "ambiguous_spend_note", note["id"],
                             f"Which purchase was “{note['description'][:60]}”?",
                             {"description": note["description"], "bank": note["bank"], "amount": note["amount"],
                              "currency": note["currency"], "noted_at": note["noted_at"],
                              "candidates": [{"id": r["id"], "source": r["source"], "currency": r["currency"],
                                              "timestamp": r["timestamp"]} for r in (_primary(g, note) for g in groups)]}, conn=conn)
            if item_id:
                from database.review import service      # imported here: the review kinds import this module
                service.annotate(conn, item_id)
            out["ambiguous"] += 1
        elif noted < expire and (edge := _feed_edge(conn, tables, note["bank"])) is not None and \
                edge > noted + timedelta(hours=hours + DATE_ONLY_EXTRA_HOURS):
            conn.execute("UPDATE spend_notes SET status='expired' WHERE id=?", (note["id"],))
            out["expired"] += 1
        else:
            out["waiting"] += 1
    if out["matched"] or out["ambiguous"] or out["expired"]:
        logger.info("spend-notes match: %s", json.dumps(out))
    return out
