import logging
from datetime import date

from dateutil.relativedelta import relativedelta

from pipeline.db import get_conn
from pipeline.settings import HISTORY_YEARS

logger = logging.getLogger(__name__)


def prune_old_data(batch_info):
    conn = get_conn()
    deleted = 0
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT date_trunc('day', max(last_watch_dt))::date
                FROM interactions
                """
            )
            newest_date = cur.fetchone()[0]
            if newest_date is None:
                raise RuntimeError("interactions is empty")
            cutoff = newest_date - relativedelta(years=HISTORY_YEARS)
            query = """
                DELETE FROM interactions
                WHERE last_watch_dt < %s
            """
            cur.execute(query, (cutoff, ))
            deleted = cur.rowcount
        conn.commit()
    except Exception as e:
        logger.error(f'Error while pruning data: {e}')
    finally:
        conn.close()

    logger.info(
        "%s lines older %s deleted from interactions",
        deleted,
        cutoff
    )
    return {
        "batch_date": batch_info["batch_date"],
        "newest_date": newest_date.isoformat() if isinstance(newest_date, date) else str(newest_date),
        "cutoff": cutoff.isoformat(),
        "deleted_rows": int(deleted),
    }