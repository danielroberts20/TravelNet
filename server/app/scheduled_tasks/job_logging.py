"""A logger for code that runs both inside a Prefect flow and from the ticker (no run context)."""
import logging

from prefect.exceptions import MissingContextError


def logger_or_fallback(getter, name: str):
    """`getter` is the module's own get_run_logger (tests patch that name); outside a flow, use a plain logger."""
    try:
        return getter()
    except MissingContextError:
        return logging.getLogger(name)
