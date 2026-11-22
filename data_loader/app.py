
import os
import io
import logging
from pathlib import Path
from datetime import timedelta

import psycopg2
import pandas as pd


DB_CONFIG = {
    "dbname": os.getenv("POSTGRES_DB", "recommendations"),
    "user": os.getenv("POSTGRES_USER", "postgres"),
    "password": os.getenv("POSTGRES_PASSWORD", "123456"),
    "host": os.getenv("POSTGRES_HOST", "database"),
    "port": os.getenv("POSTGRES_PORT", "5432"),
}

ITEMS_DATA_PATH = Path(os.getenv("ITEMS_PATH", "/data/items.csv"))
INTERACTIONS_DATA_PATH = Path(os.getenv("INTERACTIONS_PATH", "/data/interactions_trunc.csv"))
TRAINING_DIR = Path(os.getenv("TRAINING_DIR", "/data/training_data"))

CURRENT_DATASET = TRAINING_DIR / "current.parquet"

INITIAL_WINDOW_START = os.getenv("INITIAL_WINDOW_START", "2021-06-23")
INITIAL_WINDOW_END = os.getenv("INITIAL_WINDOW_END", "2021-07-12")
INITIAL_NEXT_BATCH = os.getenv("INITIAL_NEXT_BATCH", "2021-07-13")

COLUMNS = [
    "user_id",
    "item_id",
    "last_watch_dt",
    "total_dur",
    "watched_pct",
]

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    handlers=[logging.StreamHandler()]
)

logger = logging.getLogger(__name__)


class DBWriter:
    def __init__(self):
        self.conn = psycopg2.connect(**DB_CONFIG)

    def _execute(self, query, params=None, mode="modify"):
        with self.conn:
            with self.conn.cursor() as cur:
                cur.execute(query, params)

                if mode == "read_one":
                    return cur.fetchone()

                elif mode == "read_all":
                    return cur.fetchall()

    def load_items(self, file_path: Path = ITEMS_DATA_PATH):
        file_path = Path(file_path)

        if not file_path.exists():
            raise FileNotFoundError(
                f"File doesn't exist: {file_path}"
            )

        with self.conn:
            with self.conn.cursor() as cur:
                cur.execute("""
                    CREATE TEMP TABLE tmp_items (
                        row_num BIGSERIAL,
                        item_id INT,
                        item_name TEXT
                    ) ON COMMIT DROP
                """)

                with open(
                    file_path,
                    "r",
                    encoding="utf-8-sig",
                    newline=""
                ) as file:
                    cur.copy_expert(
                        """
                        COPY tmp_items (item_id, item_name)
                        FROM STDIN
                        WITH (FORMAT CSV, HEADER TRUE)
                        """,
                        file
                    )

                cur.execute("""
                    INSERT INTO items (item_id, item_name)
                    SELECT DISTINCT ON (item_id)
                        item_id,
                        item_name
                    FROM tmp_items
                    WHERE item_id IS NOT NULL
                    ORDER BY item_id, row_num DESC

                    ON CONFLICT (item_id)
                    DO UPDATE SET
                        item_name = EXCLUDED.item_name
                """)

                affected = cur.rowcount

        logger.info("Items loaded or updated: %s", affected)

    def load_csv(self, file_path):
        logger.info(f'Read file: {file_path}')
        file_path = Path(file_path)

        if not file_path.exists():
            raise FileNotFoundError(
                f"File doesn't exist: {file_path}"
            )

        data = pd.read_csv(file_path)

        missed_cols = [
            col for col in COLUMNS
            if col not in data.columns
        ]

        if missed_cols:
            raise ValueError(
                f"Columns {missed_cols} are not in CSV file"
            )

        data = data[COLUMNS].copy()

        data["user_id"] = data["user_id"].astype("int64")
        data["item_id"] = data["item_id"].astype("int64")

        data["last_watch_dt"] = pd.to_datetime(
            data["last_watch_dt"],
            errors="raise"
        )

        logger.info(
            "CSV file is read: %s lines, period of time %s - %s",
            len(data),
            data["last_watch_dt"].min(),
            data["last_watch_dt"].max()
        )

        return data

    def row_count(self):
        query = """
            SELECT COUNT(*)
            FROM interactions
        """

        return self._execute(query, mode="read_one")[0]

    def copy_frame(self, data):
        buffer = io.StringIO()
        logger.info(f'Copy data with size: {data.shape}')

        data[COLUMNS].to_csv(
            buffer,
            index=False,
            header=False,
            date_format="%Y-%m-%d %H:%M:%S.%f",
        )

        buffer.seek(0)

        with self.conn:
            with self.conn.cursor() as cur:
                cur.copy_expert(
                    """
                    COPY interactions (
                        user_id,
                        item_id,
                        last_watch_dt,
                        total_dur,
                        watched_pct
                    )
                    FROM STDIN WITH (FORMAT CSV)
                    """,
                    buffer
                )

        logger.info(
            "%s interactions added to database",
            len(data)
        )

    def refresh_state(self):
        query = """
            CREATE TABLE IF NOT EXISTS training_state (
                id INT PRIMARY KEY,
                window_start DATE NOT NULL,
                window_end DATE NOT NULL,
                next_batch_day DATE NOT NULL,
                updated_at TIMESTAMPTZ DEFAULT NOW()
            )
        """

        self._execute(query)

        query = """
            INSERT INTO training_state (
                id,
                window_start,
                window_end,
                next_batch_day
            )
            VALUES (1, %s, %s, %s)
            ON CONFLICT (id) DO NOTHING
        """

        params = (
            INITIAL_WINDOW_START,
            INITIAL_WINDOW_END,
            INITIAL_NEXT_BATCH
        )

        self._execute(query, params)

        logger.info("Training state is ready")

    def read_state(self):
        query = """
            SELECT window_start, window_end
            FROM training_state
            WHERE id = 1
        """

        return self._execute(query, mode="read_one")

    def materialise_dataset(self):
        TRAINING_DIR.mkdir(
            parents=True,
            exist_ok=True
        )

        os.chmod(TRAINING_DIR, 0o777)

        if CURRENT_DATASET.exists():
            logger.info(
                "Current dataset %s exists",
                CURRENT_DATASET
            )
            return

        window_start, window_end = self.read_state()

        end_exclusive = window_end + timedelta(days=1)

        query = """
            SELECT
                user_id,
                item_id,
                last_watch_dt,
                total_dur,
                watched_pct
            FROM interactions
            WHERE last_watch_dt >= %s
              AND last_watch_dt < %s
            ORDER BY last_watch_dt
        """

        params = (
            window_start,
            end_exclusive
        )

        rows = self._execute(
            query,
            params,
            mode="read_all"
        )

        data = pd.DataFrame(
            rows,
            columns=COLUMNS
        )

        if data.empty:
            raise ValueError(
                f"No interactions in training window: "
                f"{window_start} - {end_exclusive}"
            )

        data.to_parquet(
            CURRENT_DATASET,
            index=False
        )

        os.chmod(CURRENT_DATASET, 0o666)

        logger.info(
            "Dataset created: %s lines, period %s - %s, file: %s",
            len(data),
            data["last_watch_dt"].min(),
            data["last_watch_dt"].max(),
            CURRENT_DATASET
        )

    def process_items(self):
        self.load_items()

    def process_interactions(self):
        if self.row_count() > 0:
            logger.info(
                "Data loading skipped, interactions already exist in db"
            )
        else:
            data = self.load_csv(INTERACTIONS_DATA_PATH)
            self.copy_frame(data)

        self.refresh_state()
        self.materialise_dataset()

    def process(self):
        self.process_items()
        self.process_interactions()

    def close(self):
        self.conn.close()


if __name__ == "__main__":
    logger.info("Starting data loader service...")

    writer = DBWriter()

    try:
        writer.process()

    except Exception:
        logger.exception("Error loading data")
        raise

    finally:
        writer.close()
        logger.info("Finishing data loader service...")
