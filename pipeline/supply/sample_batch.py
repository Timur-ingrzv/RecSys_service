import psycopg2
import calendar
import pandas as pd
from pipeline.db import get_conn, COLUMNS
from pipeline.settings import SAMPLE_SIZE, SUPPLY_BATCH, TRAINING_DIR
from datetime import timedelta
import logging 

logger = logging.getLogger(__name__)


def next_date_start(max_time: pd.Timestamp) -> pd.Timestamp:
    """Возвращает дату на 1 день старше наибольшего в датасете"""
    return pd.Timestamp(max_time) + timedelta(days=1)

def shift_into_day(frame: pd.DataFrame, date_start: pd.Timestamp) -> pd.DataFrame:
    """Переписывает interactions в заданную дату.

    Исходный frame не меняется.
    """
    shifted = frame.copy()
    times = pd.to_datetime(shifted["last_watch_dt"])
    year = int(date_start.year)
    month = int(date_start.month)
    day = int(date_start.day)
    shifted["last_watch_dt"] = pd.to_datetime(
        {
            "year": year,
            "month": month,
            "day": day,
            "hour": times.dt.hour,
            "minute": times.dt.minute,
        }
    )
    return shifted

def sample_next_day():
    conn = get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT max(last_watch_dt), count(*) FROM interactions")
            max_time, row_count = cur.fetchone()
        if max_time is None or row_count == 0:
            raise RuntimeError("Mart interactions is empty, wait until data_loader finishes")

        sample_size = min(SAMPLE_SIZE, row_count)
        columns = ", ".join(COLUMNS + ["label"])
        data = pd.read_sql(
            f"""
            SELECT {columns}
            FROM interactions
            ORDER BY random()
            LIMIT %s
            """,
            conn,
            params=(sample_size,),
        )
    finally:
        conn.close()

    date_start = next_date_start(max_time)
    batch = shift_into_day(data, date_start)
    TRAINING_DIR.mkdir(exist_ok=True, parents=True)
    batch.to_parquet(SUPPLY_BATCH, index=False)
    logger.info(
        "Batch %s: %s lines of %s",
        date_start.strftime("%Y-%m-%d"),
        len(batch),
        row_count
    )
    return {
        "batch_path": str(SUPPLY_BATCH),
        "batch_date": date_start.date().isoformat(),
        "rows": int(len(batch)),
    }