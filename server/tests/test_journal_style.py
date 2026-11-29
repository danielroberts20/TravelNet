"""Learning from draft edits without keeping the texts."""
import json
import sqlite3
from unittest.mock import patch

import pytest

from database.journal import style as S
from database.journal.table import JournalTable


def test_diff_records_short_phrase_corrections_and_ignores_case_and_punctuation():
    draft = "I was based at Nomads, with a quick trip to Balaclava. I did 11,320 steps and slept 9.6 hours."
    final = "i was at nomads, then went to balaclava. slept loads."
    ops, stats = S.diff_edits(draft, final)
    before = {o["before"] for o in ops}
    assert "based" in before or any("quick trip" in b for b in before)         # the corrected phrases
    assert not any(o["before"] == "i" and o["after"] == "i" for o in ops)      # case-only change is not an edit
    assert stats["numbers_removed"] >= 2 and stats["length_ratio"] < 1
    assert stats["draft_lower_rate"] < 0.5 and stats["final_lower_rate"] == 1.0


def test_long_rewrites_and_pure_insertions_are_not_kept():
    draft = "went to the post shop"
    final = "went to the post shop to send kate's birthday package to ireland with a long story about it all"
    ops, _ = S.diff_edits(draft, final)
    assert ops == []                                                           # insertion = the user's own content
    ops, _ = S.diff_edits("a b c d e f g h i j", "x y z w v u t")
    assert ops == []                                                           # replaced block longer than MAX_PHRASE


@pytest.fixture
def conn(tmp_path):
    path = tmp_path / "t.db"
    c = sqlite3.connect(path); c.execute("CREATE TABLE places (id INTEGER PRIMARY KEY)"); c.commit(); c.close()

    def get_conn(*a, **k):
        c = sqlite3.connect(path); c.row_factory = sqlite3.Row
        c.execute("PRAGMA foreign_keys = ON;"); return c

    with patch("database.journal.table.get_conn", get_conn):
        JournalTable().init()
    c = get_conn(); yield c; c.close()


def add(conn, i, draft, final):
    conn.execute("INSERT INTO journal_entries (id, ts_utc, local_date, source, provenance, text) VALUES (?,?,?,?,?,?)",
                 (f"e{i}", "2026-11-01T00:00:00Z", "2026-11-01", "drafted", "retro", final))
    S.record_edits(conn, f"e{i}", draft, final); conn.commit()


def test_rules_need_recurrence_so_one_off_personal_edits_never_become_rules(conn):
    add(conn, 1, "Went to Kate's party in Ireland and I was based at the hostel.", "went to the party. was at the hostel.")
    rules, n = S.style_rules(conn)
    assert n == 1 and rules == []                                              # one draft: nothing learned


def test_recurring_phrase_deletions_and_habits_become_rules(conn):
    for i in range(1, 5):
        add(conn, i, f"A quick trip to the shop. Then I walked home with {i} bags and {1000 * i} steps.",
            "went to the shop. walked home with bags.")
    rules, n = S.style_rules(conn)
    text = " | ".join(rules)
    assert n == 4
    assert "Write in lowercase" in text and "Avoid numbers" in text
    assert any("quick trip" in r for r in rules)
    assert "bags" not in text.replace("with bags", "") and "Kate" not in text   # one-off content never appears
    phrase_rules = [r for r in rules if r.startswith(("Leave out", "Write \""))]
    assert phrase_rules and not any(ch.isdigit() for r in phrase_rules for ch in r)   # numbers: a habit rule, never a phrase
    assert any("Be briefer" in r for r in rules)


def test_texts_are_not_stored(conn):
    add(conn, 1, "SECRET DRAFT TEXT about somebody", "secret saved text about somebody else")
    dump = json.dumps([tuple(r) for r in conn.execute("SELECT * FROM journal_draft_edits")])
    assert "SECRET DRAFT TEXT" not in dump and "saved text about" not in dump


def test_entry_delete_cascades_its_edits(conn):
    add(conn, 1, "a b c", "a")
    conn.execute("DELETE FROM journal_entries WHERE id = 'e1'"); conn.commit()
    assert conn.execute("SELECT COUNT(*) FROM journal_draft_edits").fetchone()[0] == 0
