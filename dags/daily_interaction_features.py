"""Daily point-in-time item, user and user-item features for ranking."""

from datetime import date, datetime, timedelta, timezone

from airflow.decorators import dag, task
from airflow.operators.python import get_current_context

from pipeline.interaction_features.compute import (
    create_feature_tables,
    build_interaction_features,
)
from pipeline.interaction_features.validate import validate_interaction_features


def resolve_feature_date() -> str:
    """For a scheduled run, exclude the day of its interval end.

    Manual backfill: trigger with {"feature_date": "2021-07-14"}.
    """
    context = get_current_context()
    dag_run = context.get("dag_run")
    requested = (dag_run.conf or {}).get("feature_date") if dag_run else None
    if requested:
        return date.fromisoformat(requested).isoformat()
    return context["data_interval_end"].date().isoformat()


@dag(
    dag_id="daily_interaction_features",
    description="Daily 7/30d item, user, user-item features without current day",
    schedule="0 1 * * *",
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=45),
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
    tags=["recsys", "feature-engineering", "postgres"],
)
def daily_interaction_features():
    feature_date = task(resolve_feature_date, task_id="resolve_feature_date")()
    prepared = task(create_feature_tables, task_id="create_feature_tables")()
    created = task(build_interaction_features, task_id="build_features")(feature_date)
    task(validate_interaction_features, task_id="validate_features")(created)

    prepared >> created


daily_interaction_features()