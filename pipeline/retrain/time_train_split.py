import logging

import pandas as pd
from datetime import timedelta

from pipeline.settings import SPLITS_DIR

logger = logging.getLogger(__name__)


def time_train_test_split(window_info: dict) -> dict:
    """Делит окно по времени: 15 дней в train, 5 дней в test.

    Читает parquet окна из window_info, сортирует по transaction_time и
    сохраняет сырые части в splits/train_raw.parquet и splits/test_raw.parquet.
    Колонка времени остаётся, потому что препроцессинг сам строит календарные признаки.
    Возвращает пути к частям, дату батча и подписи месяцев train и test.
    """
    SPLITS_DIR.mkdir(parents=True, exist_ok=True)
    dataset = pd.read_parquet(window_info['dataset_path'])
    dataset['last_watch_dt'] = pd.to_datetime(dataset['last_watch_dt'])
    periods = dataset['last_watch_dt'].dt.to_period('D')
    test_date_start = (periods.max() - 4).to_timestamp()

    train = dataset[periods < test_date_start]
    test = dataset[periods >= test_date_start]
    if len(train) == 0 or len(test) == 0:
        raise RuntimeError(
            f"Not enough data: train={len(train)}, test={len(test)}"
        )

    train_path = SPLITS_DIR / 'train_raw.parquet'
    test_path = SPLITS_DIR / 'test_raw.parquet'
    train.to_parquet(train_path, index=False)
    test.to_parquet(test_path, index=False)
    logger.info(
        "Train period: %s - %s (%s lines)\n" \
        "Test period: %s - %s (%s lines)",
        train.last_watch_dt.min(),
        train.last_watch_dt.max(),
        len(train),
        test.last_watch_dt.min(),
        test.last_watch_dt.max(),
        len(test)
    )
    return {
        "train_raw_path": str(train_path),
        "test_raw_path": str(test_path),
        "batch_date": window_info['batch_date'],
        "dataset_path": window_info['dataset_path']
    }

