from collections import defaultdict
from contextlib import closing
from datetime import datetime
import io
import logging
import statistics
from typing import Any

import pandas as pd  # type: ignore

from config.general import DATA_DIR, INTERVAL_MINUTES
from upload.health.constants import METRIC_AGGREGATION, SNAKE_TO_DISPLAY
from database.connection import get_conn
from database.health.replace import (LIVE, Changes, HealthTables, is_hourly, iso, replace_points, replace_sleep,
                                     replaced_spans)
from scheduled_tasks import refresh_health

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Timestamp helpers
# ---------------------------------------------------------------------------

def parse_unix(date_str: str) -> int:
    """Parse a Health Auto Export date string to a Unix timestamp.

    Handles both full datetime strings ("2024-02-06 14:30:00 -0800")
    and date-only strings ("2024-02-06") used by aggregated sleep.
    """
    date_str = date_str.strip()
    if len(date_str) == 10:
        # Date-only — treat as midnight UTC
        dt = datetime.strptime(date_str, "%Y-%m-%d")
        return int(dt.timestamp())
    dt = datetime.strptime(date_str, "%Y-%m-%d %H:%M:%S %z")
    return int(dt.timestamp())


def bucket_timestamp(unix_ts: int, interval_minutes: int) -> int:
    """Snap a Unix timestamp down to the start of its INTERVAL_MINUTES bucket."""
    interval_seconds = interval_minutes * 60
    return (unix_ts // interval_seconds) * interval_seconds


def _parse_sources(point: dict) -> list[str]:
    """Extract sources from a data point's 'source' field.

    Sources are pipe-delimited when multiple devices contributed.
    Returns an empty list if the field is absent or blank.
    """
    raw = point.get("source", "")
    if not raw:
        return []
    return [s.strip() for s in raw.split("|") if s.strip()]


# ---------------------------------------------------------------------------
# Metric handlers
# ---------------------------------------------------------------------------

def _quantity_rows(display_name: str, units: str, data: list[dict], value_of) -> tuple[dict, list]:
    """Bucket a metric's points. Returns ({(timestamp, source): (value, unit)}, replaced time spans)."""
    buckets: dict[int, list[float]] = defaultdict(list)
    bucket_sources: dict[int, set[str]] = defaultdict(set)

    for point in data:
        if point.get("qty") is None:
            continue
        try:
            unix_ts = parse_unix(point["date"])
        except (KeyError, ValueError) as e:
            logger.warning("Skipping data point for %s - bad date: %s", display_name, e)
            continue
        bucket_ts = bucket_timestamp(unix_ts, INTERVAL_MINUTES)
        buckets[bucket_ts].append(float(point["qty"]))
        bucket_sources[bucket_ts].update(_parse_sources(point))

    rows = {}
    for bucket_ts, values in buckets.items():
        for source in (list(bucket_sources[bucket_ts]) or [None]):
            rows[(iso(bucket_ts), source)] = (value_of(values), units)
    return rows, replaced_spans(list(buckets), is_hourly(data), INTERVAL_MINUTES * 60)


def handle_standard_metric(display_name: str, units: str, data: list[dict], tables: HealthTables = LIVE) -> Changes:
    """Handle metrics with a simple `qty` field per data point.

    Buckets data points into INTERVAL_MINUTES windows and aggregates
    according to METRIC_AGGREGATION rules.
    """
    agg_type = _get_agg_type(display_name, display_name)
    rows, spans = _quantity_rows(display_name, units, data, lambda values: _aggregate(values, agg_type))
    with closing(get_conn()) as conn:
        return Changes(quantity=replace_points(conn, tables.quantity, ("value", "unit"), rows, spans, display_name))


def handle_heart_rate(display_name: str, data: list[dict], tables: HealthTables = LIVE) -> Changes:
    """Handle Heart Rate metric which has Min/Avg/Max fields per data point."""
    # bucket_ts -> {"Min": [...], "Avg": [...], "Max": [...]}
    buckets: dict[int, dict[str, list[float]]] = defaultdict(lambda: defaultdict(list))
    bucket_sources: dict[int, set[str]] = defaultdict(set)

    for point in data:
        try:
            unix_ts = parse_unix(point["date"])
        except (KeyError, ValueError) as e:
            logger.warning("Skipping heart rate point - bad date: %s", e)
            continue
        bucket_ts = bucket_timestamp(unix_ts, INTERVAL_MINUTES)
        for part in ("Min", "Avg", "Max"):
            val = point.get(part)
            if val is not None:
                buckets[bucket_ts][part].append(float(val))
        bucket_sources[bucket_ts].update(_parse_sources(point))

    rows, kept = {}, []
    for bucket_ts, values in buckets.items():
        if not all(part in values for part in ("Min", "Avg", "Max")):
            continue
        triplet = (min(values["Min"]), statistics.mean(values["Avg"]), max(values["Max"]))
        for source in (list(bucket_sources[bucket_ts]) or [None]):
            rows[(iso(bucket_ts), source)] = triplet
        kept.append(bucket_ts)

    spans = replaced_spans(kept, is_hourly(data), INTERVAL_MINUTES * 60)
    with closing(get_conn()) as conn:
        return Changes(quantity=replace_points(conn, tables.heart_rate, ("min_bpm", "avg_bpm", "max_bpm"), rows, spans))


def handle_sleep_analysis(display_name: str, data: list[dict], tables: HealthTables = LIVE) -> Changes:
    """Handle unaggregated Sleep Analysis segments.

    Each data point has startDate/endDate and a sleep stage value.
    """
    segments = []
    for point in data:
        try:
            start_unix = parse_unix(point["startDate"])
            end_unix = parse_unix(point["endDate"])
        except (KeyError, ValueError) as e:
            logger.warning("Skipping sleep segment - bad date: %s", e)
            continue

        qty = point.get("qty")
        stage = point.get("value", "Unspecified")
        duration_hr = float(qty) if qty is not None else 0.0

        for source in (_parse_sources(point) or [None]):
            segments.append((iso(start_unix), iso(end_unix), stage, duration_hr, source))

    with closing(get_conn()) as conn:
        return Changes(sleep=replace_sleep(conn, tables.sleep, segments))


def handle_special_qty(display_name: str, units: str, data: list[dict], extra_field: str,
                       tables: HealthTables = LIVE) -> Changes:
    """Handle metrics that have a qty value plus one categorical extra field.

    Used for: Handwashing (value). One row per bucket; the last event in it wins.
    """
    rows, spans = _quantity_rows(display_name, units, data, lambda values: values[-1])
    with closing(get_conn()) as conn:
        return Changes(quantity=replace_points(conn, tables.quantity, ("value", "unit"), rows, spans, display_name))


# ---------------------------------------------------------------------------
# Dispatch
# ---------------------------------------------------------------------------

# Metrics that need a dedicated handler rather than handle_standard_metric.
SPECIAL_HANDLERS = {
    "heart_rate",
    "sleep_analysis",
    "handwashing",
}

# Normalise known HAE aliases to canonical snake_case names before dispatch.
SNAKE_ALIASES: dict[str, str] = {
    "basal_energy_burned": "resting_energy",
}


def _dispatch(snake_name: str, units: str, data: list[dict], tables: HealthTables = LIVE) -> Changes:
    """Route a single metric to its dedicated handler."""
    snake_name = SNAKE_ALIASES.get(snake_name, snake_name)
    display_name = SNAKE_TO_DISPLAY.get(snake_name)
    if display_name is None:
        logger.warning("Unknown metric '%s' - no display name mapping, skipping.", snake_name)
        return Changes()

    if snake_name == "heart_rate":
        return handle_heart_rate(display_name, data, tables)
    if snake_name == "sleep_analysis":
        return handle_sleep_analysis(display_name, data, tables)
    if snake_name == "handwashing":
        return handle_special_qty(display_name, units, data, "value", tables)
    return handle_standard_metric(display_name, units, data, tables)


# ---------------------------------------------------------------------------
# Entry points
# ---------------------------------------------------------------------------

def handle_health_upload(data: dict[str, Any], tables: HealthTables = LIVE) -> None:
    """Process a full Health Auto Export payload into ``tables``.

    A newer upload replaces what is stored for the same metric and time span (database/health/replace.py). For the
    live tables, the daily summary of every day that changed is then recalculated.
    """
    logger.info("Processing health data in the background...")

    metrics = data.get("metrics")
    if not metrics:
        logger.error("No 'metrics' key found in health payload.")
        return

    processed = 0
    skipped = 0
    changes = Changes()

    for metric_obj in metrics:
        snake_name = metric_obj.get("name")
        units = metric_obj.get("units", "")
        points = metric_obj.get("data", [])

        if not snake_name:
            logger.warning("Metric object missing 'name' field, skipping.")
            skipped += 1
            continue

        if not points:
            logger.info("Metric '%s' has no data points, skipping.", snake_name)
            skipped += 1
            continue

        logger.info("Processing metric '%s' (%d points)...", snake_name, len(points))
        try:
            changed = _dispatch(snake_name, units, points, tables)
            changes.quantity |= changed.quantity
            changes.sleep |= changed.sleep
            processed += 1
        except Exception as e:
            logger.error("Error processing metric '%s': %s", snake_name, e, exc_info=True)
            skipped += 1

    logger.info(
        f"Finished processing health data: {processed} metrics processed, {skipped} skipped."
    )

    if tables == LIVE and changes:
        refresh_health.refresh(changes.quantity, changes.sleep)


# ---------------------------------------------------------------------------
# CSV/DataFrame processing (moved from models/parsers.py)
# ---------------------------------------------------------------------------

def generate_full_day_index(day: str, interval_minutes: int = INTERVAL_MINUTES) -> pd.DatetimeIndex:
    """Return a DatetimeIndex covering the full day at interval_minutes resolution."""
    return pd.date_range(
        start=f"{day} 00:00:00",
        end=f"{day} 23:59:59",
        freq=f"{interval_minutes}min"
    )

def aggregate_metric_from_csv(
    metric_name: str,
    csv_string: str,
    full_index: pd.DatetimeIndex,
    agg_config: dict
):
    """Resample a point-in-time metric CSV into a full-day interval DataFrame."""
    empty_df = pd.DataFrame(index=full_index)

    if not csv_string.strip():
        return empty_df

    df = pd.read_csv(io.StringIO(csv_string), parse_dates=[0])
    df = df.convert_dtypes()

    if df.empty:
        return empty_df

    ts_col = df.columns[0]
    df[ts_col] = pd.to_datetime(df[ts_col])
    df = df.set_index(ts_col)

    metric_rules = agg_config.get(metric_name, {})

    col_aggs = {}
    for col in df.columns:
        col_aggs[col] = metric_rules.get(col, "mean")

    resampled = df.resample(
        full_index.freq,
        origin="start_day"
    ).agg(col_aggs)

    resampled = resampled.reindex(full_index)
    resampled = resampled.add_prefix(f"{metric_name}_")

    return resampled

def process_interval_metric(
    metric_name: str,
    csv_string: str,
    full_index: pd.DatetimeIndex
):
    """Expand a Start/End interval metric CSV into a full-day interval DataFrame."""
    if not csv_string.strip():
        return pd.DataFrame(index=full_index)

    df = pd.read_csv(io.StringIO(csv_string), parse_dates=["Start", "End"])
    df = df.convert_dtypes()

    if df.empty:
        return pd.DataFrame(index=full_index)

    df["Start"] = pd.to_datetime(df["Start"])
    df["End"] = pd.to_datetime(df["End"])

    output = pd.DataFrame(index=full_index)

    interval_minutes = int(full_index.freq.delta.total_seconds() / 60)

    for _, row in df.iterrows():
        start = row["Start"]
        end = row["End"]

        day_start = full_index[0]
        day_end = full_index[-1] + full_index.freq

        start = max(start, day_start)
        end = min(end, day_end)

        if start >= end:
            continue

        mask = (full_index < end) & (full_index + full_index.freq > start)
        overlapping_intervals = full_index[mask]

        for col in df.columns:
            if col in ["Start", "End"]:
                continue

            prefixed_col = f"{metric_name}_{col}"

            if prefixed_col not in output.columns:
                output[prefixed_col] = pd.NA

            output.loc[overlapping_intervals, prefixed_col] = row[col]

    return output

def process_payload(payload: dict, day: str):
    """Join all metric DataFrames for a day and write the result to processed.csv."""
    full_index = generate_full_day_index(day, INTERVAL_MINUTES)

    final_df = pd.DataFrame(index=full_index)

    for metric_name, csv_string in payload.items():
        logger.info(f"Processing metric: {metric_name}")
        if "Start" in csv_string and "End" in csv_string:
            df_metric = process_interval_metric(
                metric_name,
                csv_string,
                full_index
            )
        else:
            df_metric = aggregate_metric_from_csv(
                metric_name,
                csv_string,
                full_index,
                METRIC_AGGREGATION
            )

        final_df = final_df.join(df_metric, how="left")

    final_df = final_df.reset_index().rename(columns={"index": "Date/Time"})
    final_df.to_csv(DATA_DIR / "processed.csv", index=False)
    return final_df


# ---------------------------------------------------------------------------
# Aggregation helpers
# ---------------------------------------------------------------------------

def _get_agg_type(metric: str, sub_metric: str) -> str:
    """Return the aggregation type ('sum', 'min', 'max', 'mean') for a metric column."""
    if metric not in METRIC_AGGREGATION:
        return "mean"
    rules = METRIC_AGGREGATION[metric]
    if sub_metric in rules:
        return rules[sub_metric]
    if rules:
        return next(iter(rules.values()))
    return "mean"


def _aggregate(values: list[float], agg_type: str) -> float:
    """Reduce a list of floats using the given aggregation type."""
    if agg_type == "sum":
        return sum(values)
    if agg_type == "min":
        return min(values)
    if agg_type == "max":
        return max(values)
    return statistics.mean(values)
