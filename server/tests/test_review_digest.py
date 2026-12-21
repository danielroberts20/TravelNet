from pathlib import Path
from unittest import mock

from config.schedules import SCHEDULE_CONFIGS
from scheduled_tasks import review_digest as rd


def test_registered_and_scheduled_for_sunday_morning():
    src = (Path(__file__).parents[1] / "app" / "deployments.py").read_text()
    assert "from scheduled_tasks.review_digest import review_digest_flow" in src and '"review-digest":' in src
    assert SCHEDULE_CONFIGS["review-digest"][0] == "0 8 * * 0"


def _run(digest):
    with mock.patch.object(rd, "build_digest", return_value=digest), mock.patch.object(rd, "send_notification") as push, \
            mock.patch.object(rd, "record_flow_result"), mock.patch.object(rd, "get_run_logger"):
        return rd.review_digest_flow.fn(), push


def test_sends_one_push_only_when_rules_handled_something():
    out, push = _run({"days": 7, "total": 0, "by_rule": {}, "body": ""})
    assert out == {"sent": False, "handled": 0} and not push.called
    out, push = _run({"days": 7, "total": 3, "by_rule": {"Zero amounts": 3}, "body": "3 × Zero amounts"})
    assert out == {"sent": True, "handled": 3}
    kw = push.call_args.kwargs
    assert "3 items handled by rules: 3 × Zero amounts" == kw["body"] and kw["time_sensitive"] is False
