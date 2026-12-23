"""
Weekly report on how good transaction categorisation is. Scheduled: Mondays 10:45.

Scores the fixed test set of reviewed transactions (ml/categoriser/evaluate.py) and stores the report in ``ml_runs``,
where the Dashboard's Finance page reads it. It changes no transaction.

The schedule never calls OpenAI: it reuses the answers from the last run that did. To ask the model again (after a
change to the model, the prompt or the category list), run the flow by hand with ``run_llm`` set. That costs a few
cents.
"""

import asyncio
from datetime import datetime, timezone

from prefect import flow, get_run_logger

from config.settings import settings
from database.connection import get_conn
from database.transaction.decisions import table as decisions_table
from llm.provider.openai import OpenAIProvider
from ml.categoriser import evaluate as evaluation
from notifications import log_on_success, notify_on_completion, record_flow_result


@flow(name="Evaluate Categoriser", on_failure=[notify_on_completion], on_crashed=[notify_on_completion],
      on_completion=[log_on_success])
async def evaluate_categoriser_flow(run_llm: bool = False):
    logger = get_run_logger()
    started_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    conn = get_conn(read_only=True)
    rows = evaluation.load_rows(conn)
    previous = evaluation.latest_params(conn)

    report, params = await evaluation.evaluate(
        rows, previous, llm=OpenAIProvider(), llm_model=settings.openai_model, run_llm=run_llm, logger=logger)
    if report is None:
        result = {"tested": 0}
    else:
        report["shadow"] = decisions_table.shadow_summary(conn)
        with get_conn() as write:
            evaluation.save_report(write, report, params, started_at)
        result = {"tested": report["holdout"]["n"], "openai_answers": report["llm"]["answered"],
                  **{m["key"]: m["accuracy_sub"] for m in report["methods"]}}
    logger.info(f"Categoriser evaluation: {result}")
    record_flow_result(result)
    short = report and (report["llm"]["answered"] < report["holdout"]["n"]
                        or report["llm"]["answered_similar"] < report["llm"]["sent_similar"])
    if run_llm and short:
        # The report is saved; fail so a paid run that fell short is not mistaken for a complete one.
        raise RuntimeError(f"OpenAI answered {report['llm']['answered']} of {report['holdout']['n']} test rows, and "
                           f"{report['llm']['answered_similar']} of {report['llm']['sent_similar']} with similar examples")
    return result


if __name__ == "__main__":
    asyncio.run(evaluate_categoriser_flow(run_llm=False))
