import psycopg2
from dateutil.relativedelta import relativedelta
import os
import io
import logging


logger = logging.getLogger(__name__)

COLUMNS = [
    "user_id",
    "item_id",
    "last_watch_dt",
    "total_dur",
    "watched_pct"
]

DB_CONFIG = {
    "dbname": os.getenv("POSTGRES_DB", "recommendations"),
    "user": os.getenv("POSTGRES_USER", "postgres"),
    "password": os.getenv("POSTGRES_PASSWORD", "123456"),
    "host": os.getenv("POSTGRES_HOST", "database"),
    "port": os.getenv("POSTGRES_PORT", "5432")
}

def get_conn():
    conn = psycopg2.connect(**DB_CONFIG)
    return conn


def copy_labeled_frame(conn, data):
    columns = COLUMNS + ["label"]

    if "label" not in data.columns:
        raise ValueError("Column 'label' is missing")

    if data["label"].isna().any():
        raise ValueError("Column 'label' contains NULL")

    if not data["label"].isin([0, 1]).all():
        raise ValueError("Column 'label' must contain only 0 or 1")

    buffer = io.StringIO()

    data[columns].to_csv(
        buffer,
        index=False,
        header=False,
        date_format="%Y-%m-%d %H:%M:%S",
    )

    buffer.seek(0)

    with conn:
        with conn.cursor() as cur:
            cur.copy_expert(
                """
                COPY interactions (
                    user_id,
                    item_id,
                    last_watch_dt,
                    total_dur,
                    watched_pct,
                    label
                )
                FROM STDIN WITH (FORMAT CSV)
                """,
                buffer
            )


def get_state(conn):
    query = """
    SELECT window_start, window_end, next_batch_day
    FROM training_state
    """
    with conn.cursor() as cur:
        cur.execute(query)
        row = cur.fetchone()
    if not row:
        raise RuntimeError('Table training_state is empty')
    result = {
        "window_start": row[0],
        "window_end": row[1],
        "next_batch_day": row[2]
    }  
    return result

def update_training_state(conn, batch_date):
    window_end = batch_date
    window_start = batch_date - relativedelta(days=20)
    next_batch = batch_date + relativedelta(days=1)
    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE training_state
            SET window_start = %s,
                window_end = %s,
                next_batch_day = %s,
                updated_at = CURRENT_TIMESTAMP
            WHERE id = 1
            """,
            (window_start, window_end, next_batch),
        )
        conn.commit()
        logger.info(
            "Training state updated: window %s — %s, next batch date %s",
            window_start,
            window_end,
            next_batch,
        ) 
