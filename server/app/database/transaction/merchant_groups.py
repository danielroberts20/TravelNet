"""
database/transaction/merchant_groups.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Merchants the owner has combined into one.

A bank does not always write a merchant the same way (with the suburb, without it, with the country). The owner picks the
**versions** that are the same merchant and gives them one name; every amount then counts under it. A version is a
reduced merchant key (``similarity.merchant_key``). Unlike a name rule (``aliases``), a combined merchant has no amount
band: it says who was paid, not what was bought.

Three side tables; ``transactions`` is never touched, so the bank's own text stays as it arrived.

  merchant_groups        the combined name.
  merchant_group_keys    the versions the owner ticked (``excluded = 0``) and left out (``excluded = 1``).
  transaction_merchants  derived: which group each transaction is in. Rebuilt by ``assign`` and safe to lose.

A payment belongs to the group of the **longest** listed version its key starts with, word for word. So a new
"corner shop hill street" joins "corner shop", while "corner shop express" stays out if the owner left it out.
"""

from datetime import datetime, timezone

from database.base import BaseTable
from database.connection import get_conn
from database.transaction.similarity import merchant_key, merchant_text

_DDL_GROUPS = """
    CREATE TABLE IF NOT EXISTS merchant_groups (
        id          INTEGER PRIMARY KEY AUTOINCREMENT,
        name        TEXT NOT NULL COLLATE NOCASE UNIQUE,
        created_at  TEXT NOT NULL
    )
"""

_DDL_KEYS = """
    CREATE TABLE IF NOT EXISTS merchant_group_keys (
        merchant_key  TEXT PRIMARY KEY,
        group_id      INTEGER NOT NULL,
        excluded      INTEGER NOT NULL DEFAULT 0
    )
"""

_DDL_ASSIGNED = """
    CREATE TABLE IF NOT EXISTS transaction_merchants (
        id            TEXT NOT NULL,
        source        TEXT NOT NULL,
        currency      TEXT NOT NULL,
        group_id      INTEGER NOT NULL,
        merchant_key  TEXT NOT NULL,
        PRIMARY KEY (id, currency, source)
    )
"""


def match(key: str, rules: dict[str, tuple[int, bool]]) -> tuple[str, int, bool] | None:
    """(listed version, group id, excluded) of the longest listed version that ``key`` starts with, or None."""
    words = key.split()
    for n in range(len(words), 0, -1):
        head = " ".join(words[:n])
        if head in rules:
            return (head, *rules[head])
    return None


def _group_of(key: str, rules: dict) -> int | None:
    found = match(key, rules)
    return found[1] if found and not found[2] else None


def _rules(conn) -> dict[str, tuple[int, bool]]:
    return {r["merchant_key"]: (r["group_id"], bool(r["excluded"]))
            for r in conn.execute("SELECT merchant_key, group_id, excluded FROM merchant_group_keys")}


def _rows(conn) -> list[dict]:
    """Every transaction that can belong to a merchant, newest first, with its reduced key."""
    rows = conn.execute(
        "SELECT id, source, currency, amount, amount_gbp, merchant, payee, description, state FROM transactions "
        "WHERE is_internal = 0 ORDER BY timestamp DESC"
    ).fetchall()
    out = []
    for r in rows:
        d = dict(r)
        d["key"] = merchant_key(merchant_text(d))
        if d["key"]:
            out.append(d)
    return out


class MerchantGroupsTable(BaseTable[None]):

    def init(self) -> None:
        with get_conn() as conn:
            conn.execute(_DDL_GROUPS)
            conn.execute(_DDL_KEYS)
            conn.execute(_DDL_ASSIGNED)

    def insert(self, record: None) -> None:
        raise NotImplementedError("Use save()")

    def assign(self, conn=None) -> int:
        """Work out which group every transaction is in, from scratch. Returns how many are in one."""
        if conn is None:
            with get_conn() as own:
                return self.assign(own)
        rules = _rules(conn)
        found = []
        if rules:
            for r in _rows(conn):
                group_id = _group_of(r["key"], rules)
                if group_id is not None:
                    found.append((r["id"], r["source"], r["currency"], group_id, r["key"]))
        conn.execute("DELETE FROM transaction_merchants")
        conn.executemany(
            "INSERT OR REPLACE INTO transaction_merchants (id, source, currency, group_id, merchant_key) "
            "VALUES (?,?,?,?,?)", found)
        return len(found)

    def versions(self) -> dict:
        """Every merchant version the owner has paid, and the combined merchants they made."""
        with get_conn(read_only=True) as conn:
            rules = _rules(conn)
            groups = [dict(r) for r in conn.execute("SELECT id, name FROM merchant_groups ORDER BY name")]
            rows = _rows(conn)
        seen: dict[str, dict] = {}
        for r in rows:
            v = seen.get(r["key"])
            if v is None:        # rows come newest first, so the label is the bank's latest way of writing it
                v = seen[r["key"]] = {"key": r["key"], "label": merchant_text(r).strip(), "count": 0, "spent_gbp": 0.0,
                                      "group_id": _group_of(r["key"], rules)}
            if r["amount"] < 0 and r["state"] not in ("FAILED", "REVERTED", "DECLINED"):
                v["count"] += 1
                v["spent_gbp"] -= r["amount_gbp"] or 0
        versions = [{**v, "spent_gbp": round(v["spent_gbp"], 2)} for v in seen.values()
                    if v["count"] or v["group_id"] is not None]
        versions.sort(key=lambda v: (-v["count"], v["key"]))
        return {"versions": versions, "groups": groups}

    def save(self, name: str, keys: list[str], group_id: int | None = None) -> dict | None:
        """Make a combined merchant from the ticked versions, or replace an existing one's name and versions.

        Versions that a ticked one would pull in but that were not ticked are remembered as left out. A version ticked
        here moves out of any other combined merchant. Returns None if ``group_id`` is unknown; raises ValueError for
        a name in use or nothing ticked.
        """
        name = name.strip()
        ticked = sorted({k for k in (merchant_key(k) for k in keys) if k})
        if not name:
            raise ValueError("Give the merchant a name")
        if not ticked:
            raise ValueError("Pick at least one version")
        with get_conn() as conn:
            if group_id is not None and not conn.execute(
                    "SELECT 1 FROM merchant_groups WHERE id = ?", (group_id,)).fetchone():
                return None
            if conn.execute("SELECT 1 FROM merchant_groups WHERE name = ? AND id IS NOT ?",
                            (name, group_id)).fetchone():
                raise ValueError("Another combined merchant already has that name")
            if group_id is None:
                group_id = conn.execute(
                    "INSERT INTO merchant_groups (name, created_at) VALUES (?, ?)",
                    (name, datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"))).lastrowid
            else:
                conn.execute("UPDATE merchant_groups SET name = ? WHERE id = ?", (name, group_id))
                conn.execute("DELETE FROM merchant_group_keys WHERE group_id = ?", (group_id,))
            others = _rules(conn)
            mine = {k: (group_id, False) for k in ticked}
            left_out = []
            for key in {r["key"] for r in _rows(conn)} - set(ticked):
                ours = match(key, mine)
                if ours is None or key in others:
                    continue
                theirs = match(key, others)
                if theirs is None or len(theirs[0]) < len(ours[0]):
                    left_out.append(key)
            conn.executemany(
                "INSERT OR REPLACE INTO merchant_group_keys (merchant_key, group_id, excluded) VALUES (?,?,?)",
                [(k, group_id, 0) for k in ticked] + [(k, group_id, 1) for k in left_out])
            self._drop_empty(conn)
            assigned = self.assign(conn)
            mine_count = conn.execute(
                "SELECT COUNT(*) FROM transaction_merchants WHERE group_id = ?", (group_id,)).fetchone()[0]
        return {"id": group_id, "name": name, "transactions": mine_count, "assigned": assigned}

    def remove(self, group_id: int) -> bool:
        """Split a combined merchant back into its versions."""
        with get_conn() as conn:
            if not conn.execute("DELETE FROM merchant_groups WHERE id = ?", (group_id,)).rowcount:
                return False
            conn.execute("DELETE FROM merchant_group_keys WHERE group_id = ?", (group_id,))
            self.assign(conn)
        return True

    @staticmethod
    def _drop_empty(conn) -> None:
        """Remove a combined merchant whose every version has moved elsewhere."""
        empty = "SELECT id FROM merchant_groups WHERE id NOT IN (SELECT group_id FROM merchant_group_keys WHERE excluded = 0)"
        conn.execute(f"DELETE FROM merchant_group_keys WHERE group_id IN ({empty})")
        conn.execute(f"DELETE FROM merchant_groups WHERE id IN ({empty})")


table = MerchantGroupsTable()
