"""Validate built snapshots before marking the Airflow run successful."""

import logging
from datetime import date

from pipeline.db import get_conn
from pipeline.interaction_features.compute import FEATURE_TABLES, COUNT_COLUMNS

logger = logging.getLogger(__name__)


def _summary_sql(table: str) -> str:
    sums = ", ".join(
        f"COALESCE(SUM({column}), 0)" for column in COUNT_COLUMNS
    )
    return f"""
        SELECT
            COUNT(*) AS row_count,
            COUNT(*) FILTER (
                WHERE (shows_7d = 0 AND
                       (ctr_7d IS NOT NULL OR favorite_rate_7d IS NOT NULL))
                   OR (shows_7d > 0 AND
                       (ctr_7d IS NULL OR favorite_rate_7d IS NULL))
                   OR (shows_30d = 0 AND
                       (ctr_30d IS NOT NULL OR favorite_rate_30d IS NOT NULL))
                   OR (shows_30d > 0 AND
                       (ctr_30d IS NULL OR favorite_rate_30d IS NULL))
            ) AS broken_rates,
            {sums}
        FROM {table}
        WHERE feature_date = %s
    """


def validate_interaction_features(built: dict) -> dict:
    day = date.fromisoformat(built["feature_date"])
    summaries = {}
    conn = get_conn()
    try:
        with conn.cursor() as cur:
            for level, (table, _, _) in FEATURE_TABLES.items():
                cur.execute(_summary_sql(table), (day,))
                row_count, broken_rates, *metric_totals = cur.fetchone()

                if row_count != built[f"{level}_rows"]:
                    raise ValueError(
                        f"{level}: expected {built[f'{level}_rows']} rows, "
                        f"found {row_count}"
                    )
                if not row_count:
                    raise ValueError(f"{level}: empty snapshot for {day}")
                if broken_rates:
                    raise ValueError(f"{level}: {broken_rates} rows have broken rates")

                summaries[level] = tuple(metric_totals)
    finally:
        conn.close()

    # Every interaction contributes once to each aggregation level.
    if len(set(summaries.values())) != 1:
        raise ValueError(
            "Mismatch in event totals between item, user and user-item snapshots"
        )

    result = {"feature_date": day.isoformat(), **{
        f"{level}_rows": built[f"{level}_rows"] for level in FEATURE_TABLES
    }}
    result["events_7d"] = int(summaries["item"][0])
    result["events_30d"] = int(summaries["item"][1])
    logger.info("Feature snapshot validated: %s", result)
    return result