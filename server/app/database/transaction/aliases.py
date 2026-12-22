"""
database/transaction/aliases.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Friendly names and known places for transactions.

``VELUDO`` on a card statement is the Jekyll and Hyde pub, a sub-place of Nomads St Kilda. The owner says so once, on
one transaction; a **rule** then remembers it for every similar transaction (same merchant by ``similarity``, amount
within the rule's band) and for future ones.

Two tables, both side tables: ``transactions`` is never touched, so a re-upload or a bank-API row cannot lose a name,
and rules keep working when the same payment arrives under a different id (upload versus API).

  transaction_aliases      the rules: a reduced merchant key, a usual amount and tolerance, and the name / known place /
                           sub-place to give. Removing a rule removes what it applied.
  transaction_annotations  what each transaction was given: origin 'rule' (with the rule's id) or 'manual' (this one
                           only). A manual annotation is never replaced by a rule. A rule never overwrites another
                           rule's annotation either: the first match wins until that rule is removed.

An amount far from the rule's usual amount is *unique* (see ``similarity``). It is not annotated; it is raised on the
review queue as ``unique_amount`` so the owner decides, once.

Amounts are judged per **visit** (see ``visits``): a payment and its tip are one amount, share one name and place, and
raise at most one item. The only rule for a merchant takes its usual amount and band from that merchant's visits.

``known_place_id`` and ``sub_place_id`` point at ``known_places`` and ``sub_places`` (the owner's named places), not at
``places`` (the geocoded cities that ``transactions.place_id`` uses).
"""

import math
from dataclasses import dataclass
from datetime import datetime, timezone
from statistics import median

from database.base import BaseTable
from database.connection import get_conn
from database.review.queue import table as review_queue
from database.transaction.lookalikes import load_candidates, lookalikes, tx_key
from database.transaction.similarity import (
    AMOUNT_TOLERANCE_ABS, AMOUNT_TOLERANCE_PCT, NAME_THRESHOLD, SAME, UNIQUE, amount_relation, key_score, merchant_key,
    merchant_text,
)
from database.transaction.visits import group_key, representatives

ORIGIN_RULE = "rule"
ORIGIN_MANUAL = "manual"
KIND_UNIQUE_AMOUNT = "unique_amount"
SPREAD_MIN_VISITS = 5       # fewer than this and the picked amount says more than the history does
SPREAD_MAX_TOL_PCT = 0.75   # the widest band history may give a rule


@dataclass
class AliasRule:
    merchant_key: str
    currency: str
    amount_centre: float
    friendly_name: str | None = None
    known_place_id: int | None = None
    sub_place_id: int | None = None
    tol_pct: float = AMOUNT_TOLERANCE_PCT
    tol_abs: float = AMOUNT_TOLERANCE_ABS


_DDL_RULES = """
    CREATE TABLE IF NOT EXISTS transaction_aliases (
        id              INTEGER PRIMARY KEY AUTOINCREMENT,
        merchant_key    TEXT NOT NULL,
        currency        TEXT NOT NULL,
        amount_centre   REAL NOT NULL,
        tol_pct         REAL NOT NULL DEFAULT 0.25,
        tol_abs         REAL NOT NULL DEFAULT 5,
        friendly_name   TEXT,
        known_place_id  INTEGER,
        sub_place_id    INTEGER,
        created_at      TEXT NOT NULL,
        CHECK (friendly_name IS NOT NULL OR known_place_id IS NOT NULL)
    )
"""

_DDL_ANNOTATIONS = """
    CREATE TABLE IF NOT EXISTS transaction_annotations (
        id              TEXT NOT NULL,
        source          TEXT NOT NULL,
        currency        TEXT NOT NULL,
        display_name    TEXT,
        known_place_id  INTEGER,
        sub_place_id    INTEGER,
        alias_id        INTEGER,
        origin          TEXT NOT NULL CHECK (origin IN ('rule', 'manual')),
        applied_at      TEXT NOT NULL,
        PRIMARY KEY (id, currency, source)
    )
"""

_INDEXES = [
    "CREATE INDEX IF NOT EXISTS idx_txn_alias_key ON transaction_aliases(merchant_key)",
    "CREATE INDEX IF NOT EXISTS idx_txn_annot_alias ON transaction_annotations(alias_id)",
]


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _anchor(conn, tx_id: str, source: str, currency: str) -> dict | None:
    row = conn.execute(
        "SELECT id, source, currency, amount, merchant, payee, description FROM transactions "
        "WHERE id = ? AND source = ? AND currency = ?",
        (tx_id, source, currency),
    ).fetchone()
    return dict(row) if row else None


def _key_of(row) -> tuple[str, str, str]:
    return row["id"], row["source"], row["currency"]


def _picked_visit(candidates: list[dict], anchor: dict) -> tuple[float, str]:
    """(amount, currency) of the visit the picked transaction belongs to."""
    me = _key_of(anchor)
    mine = next((c for c in candidates if _key_of(c) == me), None)
    return (mine["visit_amount"], mine["visit_currency"]) if mine else (anchor["amount"], anchor["currency"])


def usual_band(candidates: list[dict], rules: list[dict], key: str, currency: str,
               picked: float) -> tuple[float, float]:
    """(usual amount, tol_pct) for a new rule made from a visit of ``picked``.

    The only rule for a merchant takes the middle visit total as its usual amount and a band wide enough for the
    visits around it. With another rule for the merchant already (bands the owner chose), or little history, the
    picked amount and the default band stand.
    """
    if any(r["currency"] == currency and key_score(r["merchant_key"], key) >= NAME_THRESHOLD for r in rules):
        return picked, AMOUNT_TOLERANCE_PCT
    amounts = [
        c["visit_amount"] for c in representatives(candidates)
        if c["visit_currency"] == currency and key_score(key, c["key"]) >= NAME_THRESHOLD
        and (c["visit_amount"] < 0) == (picked < 0) and amount_relation(c["visit_amount"], picked) != UNIQUE
    ]
    if len(amounts) < SPREAD_MIN_VISITS:
        return picked, AMOUNT_TOLERANCE_PCT
    centre = round(median(amounts), 2)
    spread = max(abs(a - centre) for a in amounts) / abs(centre)
    return centre, min(max(AMOUNT_TOLERANCE_PCT, math.ceil(spread * 4) / 4), SPREAD_MAX_TOL_PCT)


def _visit_parts(conn, anchor: dict) -> list[tuple[str, str, str]]:
    """Keys of every row of the anchor's visit (itself first)."""
    parts = [_key_of(anchor)]
    key = group_key(anchor)
    if key:
        card_id, description = key
        rows = conn.execute(
            "SELECT id, source, currency FROM transactions WHERE (id = ? OR id LIKE ?) AND description = ? "
            "AND amount < 0 AND is_internal = 0", (card_id, card_id + "#%", description),
        )
        parts += [_key_of(r) for r in rows if _key_of(r) != parts[0]]
    return parts


class TransactionAliasesTable(BaseTable[AliasRule]):

    def init(self) -> None:
        with get_conn() as conn:
            conn.execute(_DDL_RULES)
            conn.execute(_DDL_ANNOTATIONS)
            for idx in _INDEXES:
                conn.execute(idx)

    def insert(self, record: AliasRule) -> int:
        with get_conn() as conn:
            return self._insert_rule(conn, record)

    @staticmethod
    def _insert_rule(conn, r: AliasRule) -> int:
        cur = conn.execute(
            "INSERT INTO transaction_aliases (merchant_key, currency, amount_centre, tol_pct, tol_abs, friendly_name, "
            "known_place_id, sub_place_id, created_at) VALUES (?,?,?,?,?,?,?,?,?)",
            (r.merchant_key, r.currency, r.amount_centre, r.tol_pct, r.tol_abs, r.friendly_name, r.known_place_id,
             r.sub_place_id, _now()),
        )
        return cur.lastrowid

    # ------------------------------------------------------------------ matching

    @staticmethod
    def _matches(rule: dict, candidates: list[dict]) -> tuple[list[dict], list[dict]]:
        """(same, unique) candidate rows for one rule row. Candidates come from ``load_candidates``."""
        same, unique = [], []
        memo: dict[str, float] = {}
        for c in candidates:
            if c["visit_currency"] != rule["currency"]:
                continue
            score = memo.get(c["key"])
            if score is None:
                score = memo[c["key"]] = key_score(rule["merchant_key"], c["key"])
            if score < NAME_THRESHOLD:
                continue
            rel = amount_relation(c["visit_amount"], rule["amount_centre"], pct=rule["tol_pct"], absolute=rule["tol_abs"])
            if rel == SAME:
                same.append(c)
            elif rel == UNIQUE:
                unique.append(c)
        return same, unique

    def preview(self, tx_id: str, source: str, currency: str, *, tol_pct: float | None = None,
                tol_abs: float | None = None) -> dict | None:
        """What a rule made from this transaction would match, without saving anything."""
        with get_conn(read_only=True) as conn:
            anchor = _anchor(conn, tx_id, source, currency)
            if anchor is None:
                return None
            candidates = load_candidates(conn)
            annotated = {
                (r["id"], r["source"], r["currency"]): r["origin"]
                for r in conn.execute("SELECT id, source, currency, origin FROM transaction_annotations")
            }
            rules = [dict(r) for r in conn.execute("SELECT merchant_key, currency FROM transaction_aliases")]
        rule = self._new_rule(candidates, rules, anchor, tol_pct=tol_pct, tol_abs=tol_abs)
        margin = max(rule["tol_abs"], rule["tol_pct"] * abs(rule["amount_centre"]))
        same, unique = self._matches(rule, candidates)
        already = [c for c in same if (c["id"], c["source"], c["currency"]) in annotated]
        slim = lambda c: {k: c[k] for k in ("id", "source", "currency", "timestamp", "amount", "merchant", "description")}  # noqa: E731
        return {
            "merchant_key": rule["merchant_key"],
            "amount_centre": rule["amount_centre"],
            "tol_pct": rule["tol_pct"],
            "tol_abs": rule["tol_abs"],
            "amount_low": round(max(abs(rule["amount_centre"]) - margin, 0), 2),
            "amount_high": round(abs(rule["amount_centre"]) + margin, 2),
            "matches": len(same),
            "already_named": len(already),
            "unique": len(representatives(unique)),
            "sample": [slim(c) for c in same[:8]],
            "unique_sample": [slim(c) for c in unique[:5]],
        }

    # ------------------------------------------------------------------ rules

    @staticmethod
    def _new_rule(candidates: list[dict], rules: list[dict], anchor: dict, *, tol_pct: float | None,
                  tol_abs: float | None) -> dict:
        """The matching part of a rule made from ``anchor``. A tolerance the caller gives keeps the picked amount."""
        key = merchant_key(merchant_text(anchor))
        picked, currency = _picked_visit(candidates, anchor)
        if tol_pct is None and tol_abs is None:
            centre, pct = usual_band(candidates, rules, key, currency, picked)
        else:
            centre, pct = picked, AMOUNT_TOLERANCE_PCT if tol_pct is None else tol_pct
        return {"merchant_key": key, "currency": currency, "amount_centre": centre, "tol_pct": pct,
                "tol_abs": AMOUNT_TOLERANCE_ABS if tol_abs is None else tol_abs}

    def create_rule(self, tx_id: str, source: str, currency: str, *, friendly_name: str | None,
                    known_place_id: int | None, sub_place_id: int | None, apply: bool = True,
                    tol_pct: float | None = None, tol_abs: float | None = None) -> dict | None:
        """Make a rule from one transaction and (by default) apply it to everything it matches.

        Returns None if the transaction does not exist. The caller has checked that a name or a place was given.
        """
        with get_conn() as conn:
            anchor = _anchor(conn, tx_id, source, currency)
            if anchor is None:
                return None
            key = merchant_key(merchant_text(anchor))
            if not key:
                raise ValueError("This transaction has no merchant name to match on")
            rules = [dict(r) for r in conn.execute("SELECT merchant_key, currency FROM transaction_aliases")]
            made = self._new_rule(load_candidates(conn), rules, anchor, tol_pct=tol_pct, tol_abs=tol_abs)
            rule_id = self._insert_rule(conn, AliasRule(
                **made, friendly_name=friendly_name, known_place_id=known_place_id, sub_place_id=sub_place_id,
            ))
            result = self.apply_rules(conn=conn, rule_id=rule_id) if apply else {"applied": 0, "flagged": 0}
        return {"id": rule_id, "merchant_key": key, **result}

    def apply_rules(self, conn=None, rule_id: int | None = None) -> dict:
        """Give every matching transaction its rule's name and place; flag unique amounts for review.

        Safe to run repeatedly: a transaction that already has an annotation is left alone, and a unique-amount item is
        raised once per transaction. Returns ``{"applied": n, "flagged": m}``.
        """
        if conn is None:
            with get_conn() as own:
                return self.apply_rules(conn=own, rule_id=rule_id)
        rules = [dict(r) for r in conn.execute(
            "SELECT * FROM transaction_aliases" + (" WHERE id = ?" if rule_id is not None else "") + " ORDER BY id",
            (rule_id,) if rule_id is not None else (),
        )]
        if not rules:
            return {"applied": 0, "flagged": 0}
        candidates = load_candidates(conn)
        taken = {
            (r["id"], r["source"], r["currency"])
            for r in conn.execute("SELECT id, source, currency FROM transaction_annotations")
        }
        applied = flagged = 0
        applied += self._follow_manual(conn, candidates, taken)
        for rule in rules:
            same, unique = self._matches(rule, candidates)
            for c in same:
                k = (c["id"], c["source"], c["currency"])
                if k in taken:
                    continue
                conn.execute(
                    "INSERT INTO transaction_annotations (id, source, currency, display_name, known_place_id, "
                    "sub_place_id, alias_id, origin, applied_at) VALUES (?,?,?,?,?,?,?,?,?)",
                    (c["id"], c["source"], c["currency"], rule["friendly_name"], rule["known_place_id"],
                     rule["sub_place_id"], rule["id"], ORIGIN_RULE, _now()),
                )
                taken.add(k)
                applied += 1
            parts: dict[str, list[dict]] = {}
            for c in unique:
                parts.setdefault(c["visit"], []).append(c)
            for c in representatives(unique):
                keys = [tx_key(p) for p in parts[c["visit"]]]
                if any(_key_of(p) in taken for p in parts[c["visit"]]) or conn.execute(
                    "SELECT 1 FROM review_queue WHERE domain = 'finance' AND kind = ? AND ref_key IN "
                    f"({','.join('?' * len(keys))})", (KIND_UNIQUE_AMOUNT, *keys),
                ).fetchone():
                    continue
                amount = c["visit_amount"] if c["visit_currency"] == c["currency"] else c["amount"]
                added = review_queue.add(
                    "finance", KIND_UNIQUE_AMOUNT, tx_key(c),
                    f"Unusual amount for {rule['friendly_name'] or rule['merchant_key']}",
                    {"id": c["id"], "source": c["source"], "currency": c["currency"], "amount": amount,
                     "timestamp": c["timestamp"], "merchant": merchant_text(c), "usual_amount": rule["amount_centre"],
                     "alias_id": rule["id"]},
                    conn=conn,
                )
                if added:
                    flagged += 1
        return {"applied": applied, "flagged": flagged}

    @staticmethod
    def _follow_manual(conn, candidates: list[dict], taken: set) -> int:
        """Give a later part of a visit (a tip) the name the owner gave another part by hand."""
        visit_of = {_key_of(c): c["visit"] for c in candidates}
        manual = {}
        for r in conn.execute("SELECT * FROM transaction_annotations WHERE origin = 'manual'"):
            if _key_of(r) in visit_of:
                manual[visit_of[_key_of(r)]] = r
        n = 0
        for c in candidates:
            row = manual.get(c["visit"])
            if row is None or _key_of(c) in taken:
                continue
            conn.execute(
                "INSERT INTO transaction_annotations (id, source, currency, display_name, known_place_id, "
                "sub_place_id, alias_id, origin, applied_at) VALUES (?,?,?,?,?,?,NULL,?,?)",
                (*_key_of(c), row["display_name"], row["known_place_id"], row["sub_place_id"], ORIGIN_MANUAL, _now()),
            )
            taken.add(_key_of(c))
            n += 1
        return n

    def remove_rule(self, rule_id: int) -> dict | None:
        """Delete a rule and the annotations it applied. Returns ``{"removed_annotations": n}`` or None if unknown."""
        with get_conn() as conn:
            if not conn.execute("SELECT 1 FROM transaction_aliases WHERE id = ?", (rule_id,)).fetchone():
                return None
            n = conn.execute(
                "DELETE FROM transaction_annotations WHERE alias_id = ? AND origin = 'rule'", (rule_id,)
            ).rowcount
            conn.execute("DELETE FROM transaction_aliases WHERE id = ?", (rule_id,))
        return {"removed_annotations": n}

    def list_rules(self) -> list[dict]:
        with get_conn(read_only=True) as conn:
            rows = conn.execute(
                """
                SELECT a.*, (SELECT COUNT(*) FROM transaction_annotations n WHERE n.alias_id = a.id) AS applied_count
                FROM transaction_aliases a ORDER BY a.created_at DESC, a.id DESC
                """
            ).fetchall()
        return [dict(r) for r in rows]

    # ------------------------------------------------------------------ one transaction only

    def set_manual(self, tx_id: str, source: str, currency: str, *, display_name: str | None,
                   known_place_id: int | None, sub_place_id: int | None) -> dict | None:
        """Name or place this one payment (every part of it). Replaces whatever it had, including a rule's."""
        with get_conn() as conn:
            anchor = _anchor(conn, tx_id, source, currency)
            if anchor is None:
                return None
            conn.executemany(
                """
                INSERT INTO transaction_annotations (id, source, currency, display_name, known_place_id, sub_place_id,
                                                     alias_id, origin, applied_at)
                VALUES (?,?,?,?,?,?,NULL,'manual',?)
                ON CONFLICT(id, currency, source) DO UPDATE SET
                    display_name = excluded.display_name, known_place_id = excluded.known_place_id,
                    sub_place_id = excluded.sub_place_id, alias_id = NULL, origin = 'manual',
                    applied_at = excluded.applied_at
                """,
                [(*part, display_name, known_place_id, sub_place_id, _now()) for part in _visit_parts(conn, anchor)],
            )
        return {"id": tx_id, "source": source, "currency": currency, "origin": ORIGIN_MANUAL}

    def clear(self, tx_id: str, source: str, currency: str) -> bool:
        with get_conn() as conn:
            anchor = _anchor(conn, tx_id, source, currency)
            parts = _visit_parts(conn, anchor) if anchor else [(tx_id, source, currency)]
            return bool(conn.executemany(
                "DELETE FROM transaction_annotations WHERE id = ? AND source = ? AND currency = ?", parts,
            ).rowcount)

    # ------------------------------------------------------------------ the hint for one transaction

    def similar(self, tx_id: str, source: str, currency: str) -> dict | None:
        """Look-alikes of one transaction: counts, a few examples, the names they were given. None if not found."""
        with get_conn(read_only=True) as conn:
            anchor = _anchor(conn, tx_id, source, currency)
            if anchor is None:
                return None
            found = lookalikes(load_candidates(conn), anchor)
            names = {
                (r["id"], r["source"], r["currency"]): r["display_name"]
                for r in conn.execute(
                    "SELECT id, source, currency, display_name FROM transaction_annotations WHERE display_name IS NOT NULL"
                )
            }
        same = found[SAME]
        shown_names = sorted({names[(r["id"], r["source"], r["currency"])] for r in same
                              if (r["id"], r["source"], r["currency"]) in names})
        return {
            "same": len(same), "distant": len(found["distant"]), "unique": len(found[UNIQUE]),
            "names": shown_names[:3],
        }


table = TransactionAliasesTable()
