"""Tests for the categoriser evaluation. All merchants are invented."""

import asyncio
import json
import sqlite3
import sys
import types

# server/app/prompt.py is private and untracked, so it does not exist in CI. Use a stand-in with the same two placeholders.
try:
    import prompt  # noqa: F401
except ImportError:
    _stub = types.ModuleType("prompt")
    _stub.TRANSACTION_PROMPT = "CATEGORIES:\n{category_block}\nPAIRS:\n{valid_pairs_block}\n"
    sys.modules["prompt"] = _stub

from ml.categoriser import evaluate as ev
from ml.categoriser import local, metrics
import numpy as np

from ml.categoriser.models import _train, memory_predict, model_predict

CAFE = ("Food & Dining", "Cafe")
SHOP = ("Groceries", "Supermarket")


def _row(i, merchant="", payee="", pair=CAFE, amount=-5.0, verdict="confirmed", original=None):
    original = original or pair
    return {
        "id": f"t{i}", "source": "test", "currency": "GBP", "timestamp": f"2026-01-{i % 28 + 1:02d}T10:00:{i:04d}",
        "amount": amount, "merchant": merchant, "payee": payee, "description": merchant or payee,
        "transaction_type": "CARD", "transaction_detail": None, "category": pair[0], "sub_category": pair[1],
        "verdict": verdict, "reviewed_at": f"2026-02-01T00:00:{i:04d}", "original_category": original[0],
        "original_sub_category": original[1], "original_confidence": 0.9,
    }


def _rows(n=50):
    rows = [_row(i, merchant="Bean Hut" if i % 2 else "Green Basket", pair=CAFE if i % 2 else SHOP) for i in range(n)]
    return sorted(rows, key=lambda r: r["timestamp"])


class FakeLLM:
    def __init__(self, pair=CAFE, skip=(), prompt="prompt"):
        self.pair, self.skip, self.prompt, self.calls = pair, set(skip), prompt, 0

    def build_transaction_prompt(self, block):
        return self.prompt + block

    async def classify_transactions(self, batch, block):
        self.calls += 1
        return {"contents": [{"id": t["id"], "category": self.pair[0], "sub_category": self.pair[1], "confidence": 0.8}
                             for t in batch if t["id"] not in self.skip]}


def _run(rows, previous, llm, run_llm=False):
    return asyncio.run(ev.evaluate(rows, previous, llm=llm, llm_model="m", run_llm=run_llm))


class TestMetrics:
    def test_unanswered_rows_lower_coverage_not_accuracy(self):
        out = metrics.score([(CAFE, 0.95), None, (CAFE, 0.65)], [CAFE, SHOP, SHOP])
        assert (out["n"], out["coverage"], out["accuracy_sub"]) == (2, 0.6667, 0.5)
        assert out["per_category"]["Food & Dining"]["precision"] == 0.5
        assert out["confusion"] == {"Food & Dining": {"Food & Dining": 1}, "Groceries": {"Food & Dining": 1}}
        assert [b["n"] for b in out["calibration"]["bins"]] == [1, 1]
        assert out["at_threshold"][-1] == {"threshold": 0.9, "coverage": 0.3333, "n": 1,
                                           "accuracy_sub": 1.0, "accuracy_cat": 1.0}

    def test_no_probabilities_means_no_calibration(self):
        assert metrics.score([(CAFE, None)], [CAFE])["calibration"] is None


class TestMethods:
    def test_live_memory_skips_rows_with_no_merchant(self):
        train = [_row(1, payee="Corner Stall")]
        test = [_row(2, payee="corner  stall")]
        assert memory_predict(train, test, merchant_only=True) == [None]
        assert memory_predict(train, test) == [(CAFE, None)]

    def test_memory_is_silent_when_history_disagrees_or_direction_differs(self):
        train = [_row(1, "Bean Hut"), _row(2, "Bean Hut", pair=SHOP), _row(3, "Green Basket", pair=SHOP)]
        assert memory_predict(train, [_row(4, "Bean Hut")]) == [None]
        assert memory_predict(train, [_row(5, "Green Basket", amount=5.0)]) == [None]

    def test_model_learns_and_is_repeatable(self):
        train, test = _rows(40), [_row(90, "Bean Hut"), _row(91, "Green Basket")]
        first = model_predict(train, test)
        assert [p[0] for p in first] == [CAFE, SHOP]
        assert all(0.5 < p[1] <= 1 for p in first)
        assert [p[0] for p in model_predict(train, test, calibrate=False)] == [CAFE, SHOP]
        assert model_predict(train, test) == first


class TestLocalSteps:
    def test_memory_ignores_changing_numbers(self):
        train = [_row(1, payee="Top up card *1234 ref 99")]
        assert memory_predict(train, [_row(2, payee="Top up card *8765 ref 3")]) == [(CAFE, None)]
        assert memory_predict(train, [_row(3, payee="Top up card *8765 ref 3")], merchant_only=True) == [None]

    def test_the_quicker_form_for_few_rows_gives_the_same_model(self):
        x = np.random.default_rng(1).random((12, 30))
        y = np.eye(3)[np.arange(12) % 3]
        quick, plain = _train(x, y, by_row=True), _train(x, y, by_row=False)
        assert np.allclose(quick[0], plain[0]) and np.allclose(quick[1], plain[1])

    def test_memory_answers_first_and_an_unsure_model_passes_the_row_on(self, monkeypatch):
        train = _rows(40)
        remembered, unknown = local.answers(train, [_row(90, "Bean Hut"), _row(91, "Zed", amount=900.0)])
        assert remembered == ("memory", CAFE, 1.0)
        monkeypatch.setattr(local, "MIN_CONFIDENCE", 1.01)
        assert local.answers(train, [_row(91, "Zed", amount=900.0)]) == [None]
        assert local.answers([], [_row(91, "Zed")]) == [None]


class TestSimilarExamples:
    def test_the_closest_come_first_and_the_same_answer_is_shown_once(self):
        train = [_row(1, "Bean Hut"), _row(2, "Bean Hut"), _row(3, "Green Basket", pair=SHOP)]
        picked = local.similar_examples(train, [_row(9, "Green Basket")])
        assert [r["merchant"] for r in picked][0] == "Green Basket" and len(picked) <= 3
        assert [r["merchant"] for r in picked].count("Bean Hut") == 1

    def test_transfers_and_income_are_never_examples(self):
        train = [_row(1, "Own Account", pair=("Transfers", "Internal Transfer")), _row(2, "Bean Hut")]
        assert [r["merchant"] for r in local.similar_examples(train, [_row(9, "Own Account")])] == ["Bean Hut"]

    def test_an_unsure_transfer_guess_is_kept_rather_than_sent_to_openai(self, monkeypatch):
        transfer = ("Transfers", "Internal Transfer")
        monkeypatch.setattr(local, "model_predict", lambda train, rows: [(transfer, 0.4), (CAFE, 0.4)])
        held, passed = local.answers(_rows(), [_row(90, "Zed"), _row(91, "Yon")])
        assert held == ("model", transfer, 0.4) and passed is None


class TestHoldout:
    def test_newest_fifth_is_frozen_and_training_is_older(self):
        train, test, frozen = ev.split(_rows(50))
        assert (len(train), len(test)) == (40, 10)
        assert max(r["timestamp"] for r in train) < min(r["timestamp"] for r in test)
        later = _rows(50) + [dict(_row(99, "Bean Hut"), timestamp="2026-03-01T00:00:00")]
        assert ev.split(later, frozen)[2] == frozen
        assert len(ev.split(later, frozen)[1]) == 10

    def test_rows_after_the_cut_off_date_are_not_drawn(self):
        rows = _rows(10) + [dict(_row(99, "Bean Hut"), timestamp="2027-01-01T00:00:00")]
        assert "t99|test|GBP" not in ev.split(rows)[2]


class TestEvaluate:
    def test_openai_is_not_called_unless_asked(self):
        llm = FakeLLM()
        report, _ = _run(_rows(), {}, llm)
        assert llm.calls == 0
        assert [m["key"] for m in report["methods"]] == [
            "first_guess", "memory_live", "memory", "model", "memory_model"]

    def test_answers_are_cached_and_reused_until_the_prompt_changes(self):
        llm = FakeLLM()
        report, params = _run(_rows(), {}, llm, run_llm=True)
        assert report["llm"]["answered"] == 10 and llm.calls == 1
        assert {m["key"]: m["openai_share"] for m in report["methods"]}["llm"] == 1.0
        assert [m["key"] for m in report["methods"]][:3] == ["live", "llm", "layered"]

        again, params2 = _run(_rows(), params, llm, run_llm=True)
        assert llm.calls == 1 and again["llm"]["answered"] == 10

        changed, kept = _run(_rows(), params2, FakeLLM(prompt="new"))
        assert changed["llm"]["answered"] == 10 and "changed" in changed["llm"]["note"]
        assert kept["llm"] == params2["llm"]

    def test_editing_an_old_review_keeps_the_openai_rows_in_the_report(self):
        _, params = _run(_rows(), {}, FakeLLM(), run_llm=True)
        rows = _rows()
        rows[0]["verdict"], rows[0]["category"], rows[0]["sub_category"] = "corrected", *CAFE
        report, _ = _run(rows, params, FakeLLM())
        assert [m["key"] for m in report["methods"]][:3] == ["live", "llm", "layered"]
        assert "changed" in report["llm"]["note"]

    def test_a_paid_run_that_gets_nothing_keeps_the_earlier_answers(self):
        _, params = _run(_rows(), {}, FakeLLM(), run_llm=True)
        ids = {f"e{i:04d}" for i in range(10)}
        _, after = _run(_rows(), params, FakeLLM(prompt="new", skip=ids), run_llm=True)
        assert after["llm"] == params["llm"]

    def test_rows_the_local_steps_pass_on_are_asked_again_with_similar_examples(self, monkeypatch):
        monkeypatch.setattr(local, "answers", lambda train, rows: [None] * 2 + [("memory", CAFE, 1.0)] * (len(rows) - 2))
        llm = FakeLLM()
        report, params = _run(_rows(), {}, llm, run_llm=True)
        assert llm.calls == 2 and len(params["similar"]["answers"]) == 2
        assert (report["llm"]["answered_similar"], report["llm"]["sent_similar"]) == (2, 2)
        layered = next(m for m in report["methods"] if m["key"] == "layered")
        assert layered["name"].endswith("with similar past transactions") and layered["openai_share"] == 0.2

    def test_names_never_seen_in_training_are_scored_apart(self):
        rows = _rows()
        rows[-1]["merchant"] = "New Kiosk"
        report, _ = _run(rows, {}, FakeLLM(), run_llm=True)
        llm = next(m for m in report["methods"] if m["key"] == "llm")
        assert report["holdout"]["new_names"] == 1 and llm["new_names"]["n"] == 1
        low, high = llm["interval_sub"]
        assert low < llm["accuracy_sub"] < high

    def test_only_missing_rows_are_asked_again(self):
        _, params = _run(_rows(), {}, FakeLLM(skip={"e0000"}), run_llm=True)
        report, _ = _run(_rows(), params, FakeLLM(), run_llm=True)
        assert (report["llm"]["answered"], report["llm"]["asked_this_run"]) == (10, 1)

    def test_invalid_pair_counts_as_uncategorised(self):
        report, _ = _run(_rows(), {}, FakeLLM(pair=("Nope", "Nothing")), run_llm=True)
        llm = next(m for m in report["methods"] if m["key"] == "llm")
        assert llm["accuracy_sub"] == 0.0 and llm["per_category"]["Miscellaneous"]["predicted"] == 10

    def test_nothing_reviewed(self):
        assert _run([], {}, FakeLLM()) == (None, {})


class TestStorage:
    def test_round_trip_and_report_holds_no_transaction_details(self):
        conn = sqlite3.connect(":memory:")
        conn.execute("CREATE TABLE ml_runs (id INTEGER PRIMARY KEY, model TEXT, version TEXT, status TEXT, "
                     "compute_host TEXT, started_at TEXT, finished_at TEXT, params_json TEXT, notes TEXT)")
        report, params = _run(_rows(), {}, FakeLLM(), run_llm=True)
        ev.save_report(conn, report, params, "2026-01-01T00:00:00Z")
        assert ev.latest_params(conn) == params
        stored = conn.execute("SELECT notes FROM ml_runs").fetchone()[0]
        assert json.loads(stored)["holdout"]["n"] == 10
        for private in ("Bean Hut", "Green Basket", "t49|"):
            assert private not in stored
