"""Point-in-time interaction feature snapshots stored in PostgreSQL.

For feature_date D, only events from [D-30 days, D) are used.
All events occurring on date D are excluded.
"""

import logging
from datetime import date

from pipeline.db import get_conn

logger = logging.getLogger(__name__)

# Static identifiers are defined in this module, not taken from user inputs.
FEATURE_TABLES = {
    "item": ("item_event_features_daily", "item_id", "item_id"),
    "user": ("user_event_features_daily", "user_id", "user_id"),
    "user_item": (
        "user_item_event_features_daily", "user_id INT NOT NULL, item_id INT NOT NULL",
        "user_id, item_id",
    ),
}

COUNT_COLUMNS = (
    "events_7d", "events_30d",
    "shows_7d", "shows_30d",
    "clicks_7d", "clicks_30d",
    "favorites_7d", "favorites_30d",
)

RATE_COLUMNS = (
    "ctr_7d", "ctr_30d",
    "favorite_rate_7d", "favorite_rate_30d",
)


def _create_table_sql(level: str) -> str:
    table, keys, pk = FEATURE_TABLES[level]
    if level != "user_item":
        keys = f"{keys} INT NOT NULL"
    counts = ",\n".join(f"{col} BIGINT NOT NULL" for col in COUNT_COLUMNS)
    rates = ",\n".join(f"{col} DOUBLE PRECISION" for col in RATE_COLUMNS)
    return f"""
        CREATE TABLE IF NOT EXISTS {table} (
            feature_date DATE NOT NULL,
            {keys},
            {counts},
            {rates},
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            PRIMARY KEY (feature_date, {pk}),
            CHECK (events_7d >= 0 AND events_30d >= events_7d),
            CHECK (shows_7d >= 0 AND shows_30d >= shows_7d),
            CHECK (clicks_7d >= 0 AND clicks_30d >= clicks_7d),
            CHECK (favorites_7d >= 0 AND favorites_30d >= favorites_7d),
            CHECK (events_7d = shows_7d + clicks_7d + favorites_7d),
            CHECK (events_30d = shows_30d + clicks_30d + favorites_30d),
            CHECK (ctr_7d IS NULL OR ctr_7d >= 0),
            CHECK (ctr_30d IS NULL OR ctr_30d >= 0),
            CHECK (favorite_rate_7d IS NULL OR favorite_rate_7d >= 0),
            CHECK (favorite_rate_30d IS NULL OR favorite_rate_30d >= 0)
        );
    """


def create_feature_tables() -> None:
    """Create new marts without changing existing item_features_daily."""
    conn = get_conn()
    try:
        with conn:
            with conn.cursor() as cur:
                for level in FEATURE_TABLES:
                    cur.execute(_create_table_sql(level))
    finally:
        conn.close()
    logger.info("Interaction feature tables are ready")


CHECK_SOURCE_SQL = """
    SELECT
        COUNT(*) AS events,
        COUNT(*) FILTER (
            WHERE label IS NULL OR label NOT IN (0, 1, 2)
        ) AS invalid_labels
    FROM interactions
    WHERE last_watch_dt >= %s::date - INTERVAL '30 days'
      AND last_watch_dt < %s::date
"""

# All three aggregate levels computed in a single pass through the 30-day source.
# Grouping bit = 1 means that dimension was aggregated away.
CREATE_TEMP_SQL = """
    CREATE TEMP TABLE tmp_interaction_features ON COMMIT DROP AS
    SELECT
        GROUPING(i.user_id) AS user_grouped,
        GROUPING(i.item_id) AS item_grouped,
        i.user_id,
        i.item_id,
        COUNT(*) FILTER (
            WHERE i.last_watch_dt >= b.feature_date - INTERVAL '7 days'
        ) AS events_7d,
        COUNT(*) AS events_30d,
        COUNT(*) FILTER (
            WHERE i.label = 0
              AND i.last_watch_dt >= b.feature_date - INTERVAL '7 days'
        ) AS shows_7d,
        COUNT(*) FILTER (WHERE i.label = 0) AS shows_30d,
        COUNT(*) FILTER (
            WHERE i.label = 1
              AND i.last_watch_dt >= b.feature_date - INTERVAL '7 days'
        ) AS clicks_7d,
        COUNT(*) FILTER (WHERE i.label = 1) AS clicks_30d,
        COUNT(*) FILTER (
            WHERE i.label = 2
              AND i.last_watch_dt >= b.feature_date - INTERVAL '7 days'
        ) AS favorites_7d,
        COUNT(*) FILTER (WHERE i.label = 2) AS favorites_30d
    FROM interactions AS i
    CROSS JOIN (SELECT %s::date AS feature_date) AS b
    WHERE i.last_watch_dt >= b.feature_date - INTERVAL '30 days'
      AND i.last_watch_dt < b.feature_date
    GROUP BY GROUPING SETS (
        (i.item_id),
        (i.user_id),
        (i.user_id, i.item_id)
    )
"""


def _insert_sql(level: str) -> str:
    table, _, _ = FEATURE_TABLES[level]
    key_cols = "user_id, item_id" if level == "user_item" else f"{level}_id"
    grouping = {
        "item": "user_grouped = 1 AND item_grouped = 0",
        "user": "user_grouped = 0 AND item_grouped = 1",
        "user_item": "user_grouped = 0 AND item_grouped = 0",
    }[level]
    counts = ", ".join(COUNT_COLUMNS)
    return f"""
        INSERT INTO {table} (
            feature_date, {key_cols}, {counts},
            ctr_7d, ctr_30d, favorite_rate_7d, favorite_rate_30d
        )
        SELECT
            %s::date, {key_cols}, {counts},
            clicks_7d::DOUBLE PRECISION / NULLIF(shows_7d, 0),
            clicks_30d::DOUBLE PRECISION / NULLIF(shows_30d, 0),
            favorites_7d::DOUBLE PRECISION / NULLIF(shows_7d, 0),
            favorites_30d::DOUBLE PRECISION / NULLIF(shows_30d, 0)
        FROM tmp_interaction_features
        WHERE {grouping}
    """


def build_interaction_features(feature_date: str) -> dict:
    """Atomically replace daily item, user and user-item snapshots.

    Repeating the task for the same date produces no duplicate rows.
    Feature date must be ISO YYYY-MM-DD. A day without source events
    in the entire lookback interval fails loudly instead of silently
    publishing an empty feature snapshot.
    """
    day = date.fromisoformat(feature_date)
    counts = {}
    conn = get_conn()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(CHECK_SOURCE_SQL, (day, day))
                events, invalid = cur.fetchone()
                if invalid:
                    raise ValueError(
                        f"{invalid} interactions have invalid labels in 30d window"
                    )
                if events == 0:
                    raise ValueError(f"No events in 30d window before {day}")

                cur.execute(CREATE_TEMP_SQL, (day,))

                for level, (table, _, _) in FEATURE_TABLES.items():
                    cur.execute(
                        f"DELETE FROM {table} WHERE feature_date = %s",
                        (day,),
                    )
                    cur.execute(_insert_sql(level), (day,))
                    counts[f"{level}_rows"] = int(cur.rowcount)
    finally:
        conn.close()

    result = {"feature_date": day.isoformat(), **counts}
    logger.info("Daily interaction features calculated: %s", result)
    return result
