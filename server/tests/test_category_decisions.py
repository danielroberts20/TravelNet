"""The categorise flow's record of what it wrote: undo, shadow comparison, and the three modes. Merchants invented."""

import sqlite3
import sys
import types
from unittest.mock import MagicMock, patch

# server/app/prompt.py is private and untracked, so it does not exist in CI. Use a stand-in with the same two placeholders.
try:
    import prompt  # noqa: F401
except ImportError:
    _stub = types.ModuleType("prompt")
    _stub.TRANSACTION_PROMPT = "CATEGORIES:\n{category_block}\nPAIRS:\n{valid_pairs_block}\n"
    sys.modules["prompt"] = _stub

import pytest

from database.transaction import decisions as dec
from scheduled_tasks import categorise_transactions as flow

CAFE = ("Food & Dining", "Cafe")
SHOP = ("Groceries", "Supermarket")


@pytest.fixture
def conn():
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.execute("CREATE TABLE transactions (id TEXT, source TEXT, currency TEXT, category TEXT, sub_category TEXT, "
                 "confidence REAL)")
    conn.execute("CREATE TABLE category_feedback (id TEXT, source TEXT, currency TEXT, category TEXT, sub_category TEXT)")
    conn.execute(dec._DDL)
    conn.executemany("INSERT INTO transactions VALUES (?, 'test', 'GBP', NULL, NULL, NULL)", [("a",), ("b",), ("c",)])
    with patch.object(dec, "get_conn", lambda **kw: conn), patch.object(flow, "get_conn", lambda **kw: conn), \
            patch.object(flow, "get_run_logger", MagicMock()):
        yield conn


def _item(tx, pair=CAFE, confidence=0.9, step=None):
    out = {"id": tx, "src": "test", "cur": "GBP", "category": pair[0], "sub_category": pair[1], "confidence": confidence}
    return {**out, "step": step} if step else out


def _write(items, proposals=None, mode="shadow", run_at="2026-01-01T00:00:00Z"):
    return flow.update_transaction_categories.fn(items, run_at, mode, proposals or {})


def _tx(conn, tx):
    r = conn.execute("SELECT category, sub_category, confidence FROM transactions WHERE id = ?", (tx,)).fetchone()
    return tuple(r)


def test_each_write_records_the_step_and_what_was_there_before(conn):
    assert _write([_item("a"), _item("missing")], {("a", "test", "GBP"): ("model", SHOP, 0.85)}) == 1
    row = dict(conn.execute("SELECT * FROM category_decisions").fetchone())
    assert (row["step"], row["category"], row["previous_category"]) == ("openai", "Food & Dining", None)
    assert (row["local_step"], row["local_category"], row["local_confidence"]) == ("model", "Groceries", 0.85)


def test_undo_restores_the_run_but_not_reviewed_or_since_changed_rows(conn):
    _write([_item("a"), _item("b"), _item("c")])
    conn.execute("INSERT INTO category_feedback VALUES ('b', 'test', 'GBP', ?, ?)", CAFE)
    conn.execute("UPDATE transactions SET category = 'Shopping' WHERE id = 'c'")
    assert dec.table.undo("2026-01-01T00:00:00Z") == {"restored": 1, "left_alone": 2}
    assert _tx(conn, "a") == (None, None, None)
    assert _tx(conn, "b")[0] == "Food & Dining" and _tx(conn, "c")[0] == "Shopping"
    assert dec.table.undo("2026-01-01T00:00:00Z") == {"restored": 0, "left_alone": 2}


def test_shadow_summary_compares_local_steps_with_what_was_written(conn):
    assert dec.table.shadow_summary(conn) is None
    proposals = {("a", "test", "GBP"): ("memory", CAFE, 1.0), ("b", "test", "GBP"): ("model", SHOP, 0.9)}
    _write([_item("a"), _item("b"), _item("c")], proposals)
    conn.execute("INSERT INTO category_feedback VALUES ('b', 'test', 'GBP', ?, ?)", SHOP)
    summary = dec.table.shadow_summary(conn)
    assert (summary["rows"], summary["local_answered"], summary["agreed"]) == (3, 2, 1)
    assert (summary["reviewed"], summary["local_right"], summary["written_right"]) == (1, 1, 0)


def test_live_mode_lets_the_local_steps_answer_and_passes_the_rest_on(conn):
    rows = [{"id": "a", "source": "test", "currency": "GBP"}, {"id": "b", "source": "test", "currency": "GBP"}]
    answered, rest = flow.split_local(rows, {("a", "test", "GBP"): ("model", SHOP, 0.92)})
    assert answered == [_item("a", SHOP, 0.92, "model")] and rest == rows[1:]


def test_a_failing_local_step_is_skipped(conn):
    logger = MagicMock()
    with patch.object(flow.local, "load_rows", side_effect=RuntimeError("boom")):
        assert flow.local_proposals([{"id": "a"}], logger) == {}
    logger.warning.assert_called_once()


def test_each_batch_sees_similar_examples_and_falls_back_if_picking_fails():
    logger = MagicMock()
    example = {"currency": "GBP", "merchant": "Bean Hut", "amount": -4.0, "category": CAFE[0], "sub_category": CAFE[1]}
    with patch.object(flow.local, "similar_examples", return_value=[example]):
        block = flow.examples_for([example], [example], "latest corrections", logger)
    assert block.startswith("### OWNER'S SIMILAR PAST TRANSACTIONS") and "Bean Hut" in block
    with patch.object(flow.local, "similar_examples", side_effect=RuntimeError("boom")):
        assert flow.examples_for([example], [example], "latest corrections", logger) == "latest corrections"
