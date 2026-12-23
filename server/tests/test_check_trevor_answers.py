"""The weekly Trevor check: what it sends and when it warns."""
from scheduled_tasks import check_trevor_answers as mod


def result(**kw):
    return {"passed": 10, "total": 10, "failed": [], "stopped": "", "cost_usd": 0.3, "month_spend_usd": 0.3,
            "month_budget_usd": 4.0, "budget_warning": False, **kw}


def test_all_passing_is_quiet():
    assert mod.warning_for(result()) is None


def test_failures_stops_budget_and_skips_warn():
    assert "failed: a" in mod.warning_for(result(passed=9, failed=["a"]))
    assert "cap" in mod.warning_for(result(stopped="spending cap"))
    assert "$3.00 of the $4.00" in mod.warning_for(result(month_spend_usd=3.0, budget_warning=True))
    assert "skipped" in mod.warning_for({"skipped": "budget", "month_spend_usd": 3.9, "month_budget_usd": 4.0})


def test_posts_only_to_the_weekly_endpoint():
    seen = {}

    class Reply:
        def raise_for_status(self):
            pass

        def json(self):
            return result()

    def post(url, **kw):
        seen.update(url=url, **kw)
        return Reply()

    mod.post_weekly(post=post)
    assert seen["url"].endswith("/evals/weekly") and "json" not in seen
