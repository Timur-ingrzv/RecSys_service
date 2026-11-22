import logging
from dateutil.relativedelta import relativedelta
import pandas as pd
from airflow.exceptions import AirflowSkipException
from pathlib import Path

from pipeline.db import get_conn, COLUMNS, get_state
from pipeline.settings import TRAINING_DIR

logger = logging.getLogger(__name__)


def extract_batch():
    try:
        conn = get_conn()
        state = get_state(conn)
        batch_start = state['next_batch_day']
        batch_end = batch_start + relativedelta(days=1)
        logger.info(
            "Current period: %s - %s, extract: %s",
            state['window_start'],
            state['window_end'],
            batch_start
        )
        cols = ', '.join(COLUMNS)
        query = f"""
        SELECT {cols} 
        FROM interactions
        WHERE last_watch_dt >= %s AND
        last_watch_dt < %s
        ORDER BY last_watch_dt
        """
        data = pd.read_sql(
            query,
            con=conn,
            params=(batch_start, batch_end)
        )
    finally:
        conn.close()

    if len(data) == 0:
        raise AirflowSkipException(
            f"No data for day {batch_start}"
        )
    batch_path = TRAINING_DIR / f"{batch_start.strftime('%Y_%m_%d')}.parquet"
    data.to_parquet(batch_path, index=False)
    logger.info(
        "Extracted batch: %s lines, period: %s - %s",
        len(data),
        data.last_watch_dt.min(),
        data.last_watch_dt.max()
    )
    return {
        "batch_path": str(batch_path),
        "batch_date": batch_start.isoformat()
    }
