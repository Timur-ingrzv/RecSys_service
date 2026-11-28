import logging

import numpy as np
import pandas as pd

from pipeline.settings import DQ_RULES, SPLITS_DIR

logger = logging.getLogger(__name__)

COLUMNS = [
    "user_id",
    "item_id",
    "last_watch_dt",
    "total_dur",
    "watched_pct",
]


def result(name, description, dataset, passed, value, threshold,
           severity="CRITICAL", details=None):
    return {
        "name": name,
        "description": description,
        "severity": severity,
        "passed": bool(passed),
        "value": value,
        "threshold": threshold,
        "dataset": dataset,
        "details": details,
    }


def rule_schema(df, dataset):
    missing = sorted(set(COLUMNS) - set(df.columns))

    return result(
        "schema",
        "Наличие обязательных колонок",
        dataset,
        not missing,
        missing,
        [],
        details={"missing_columns": missing},
    )


def rule_not_empty(df, dataset):
    return result(
        "not_empty",
        "Датасет не пустой",
        dataset,
        len(df) > 0,
        len(df),
        "> 0",
    )


def rule_missing_values(df, dataset):
    ratios = df[COLUMNS].isna().mean()
    ratio = float(ratios.max())
    column = str(ratios.idxmax())
    limit = DQ_RULES["missing_ratio_max"]

    return result(
        "missing_values",
        "Максимальная доля NULL в одной колонке",
        dataset,
        ratio <= limit,
        round(ratio, 5),
        limit,
        details={"worst_column": column},
    )


def rule_ids(df, dataset):
    invalid_counts = {}

    for col in ("user_id", "item_id"):
        vals = pd.to_numeric(
            df[col], errors="coerce"
        ).to_numpy(dtype=np.float64, na_value=np.nan)

        bad = (
            (~np.isfinite(vals))
            | (vals < 0)
            | (vals != np.floor(vals))
        )

        invalid_counts[col] = int(bad.sum())

    count = sum(invalid_counts.values())

    return result(
        "valid_ids",
        "ID — целые неотрицательные числа",
        dataset,
        count == 0,
        count,
        0,
        details=invalid_counts,
    )


def rule_dates(df, dataset):
    dates = pd.to_datetime(
        df["last_watch_dt"], errors="coerce"
    )
    count = int(dates.isna().sum())

    return result(
        "valid_dates",
        "Корректный last_watch_dt",
        dataset,
        count == 0,
        count,
        0,
    )


def rule_duration(df, dataset):
    vals = pd.to_numeric(
        df["total_dur"], errors="coerce"
    ).to_numpy(dtype=np.float64, na_value=np.nan)

    invalid = (
        (~np.isfinite(vals))
        | (vals < DQ_RULES["total_dur_min"])
    )
    count = int(invalid.sum())

    return result(
        "total_dur_range",
        "Длительность просмотра неотрицательная и конечная",
        dataset,
        count == 0,
        count,
        0,
        details={"min_allowed": DQ_RULES["total_dur_min"]},
    )


def rule_watched_pct(df, dataset):
    vals = pd.to_numeric(
        df["watched_pct"], errors="coerce"
    ).to_numpy(dtype=np.float64, na_value=np.nan)

    lo = DQ_RULES["watched_pct_min"]
    hi = DQ_RULES["watched_pct_max"]

    invalid = (
        (~np.isfinite(vals))
        | (vals < lo)
        | (vals > hi)
    )
    count = int(invalid.sum())

    return result(
        "watched_pct_range",
        "Процент просмотра в допустимом диапазоне",
        dataset,
        count == 0,
        count,
        0,
        details={"range": [lo, hi]},
    )


def rule_duplicates(df, dataset):
    ratio = float(df[COLUMNS].duplicated().mean())
    limit = DQ_RULES["duplicate_ratio_max"]

    return result(
        "duplicates",
        "Доля полных дублей строк",
        dataset,
        ratio <= limit,
        round(ratio, 5),
        limit,
        severity="WARNING",
        details={"key": "all five columns"},
    )


def rule_temporal_split(train, test):
    train_dates = pd.to_datetime(
        train["last_watch_dt"], errors="coerce"
    ).dropna()

    test_dates = pd.to_datetime(
        test["last_watch_dt"], errors="coerce"
    ).dropna()

    if train_dates.empty or test_dates.empty:
        return result(
            "temporal_leakage",
            "Train строго раньше test",
            "split",
            False,
            None,
            "train_max < test_min",
        )

    train_max = train_dates.max()
    test_min = test_dates.min()

    return result(
        "temporal_leakage",
        "Train строго раньше test",
        "split",
        train_max < test_min,
        str(train_max),
        f"< {test_min}",
        details={
            "train_max": str(train_max),
            "test_min": str(test_min),
        },
    )


def rule_cold_start(train, test, col, name, threshold):
    unknown = ~test[col].isin(train[col])
    ratio = float(unknown.mean()) if len(test) else 1.0

    return result(
        name,
        f"Доля строк test с новым {col}",
        "test",
        ratio <= threshold,
        round(ratio, 5),
        threshold,
        severity="WARNING",
        details={"unseen_rows": int(unknown.sum())},
    )


def run_checks():
    """Проверка исходных train/test сплитов до кодирования ID."""

    train_path = SPLITS_DIR / "train_raw.parquet"
    test_path = SPLITS_DIR / "test_raw.parquet"

    for path in (train_path, test_path):
        if not path.exists():
            raise FileNotFoundError(
                f"DQ dataset does not exist: {path}"
            )

    datasets = {
        "train": pd.read_parquet(train_path),
        "test": pd.read_parquet(test_path),
    }

    rules = (
        rule_missing_values,
        rule_ids,
        rule_dates,
        rule_duration,
        rule_watched_pct,
        rule_duplicates,
    )

    results = []

    for name, df in datasets.items():
        schema = rule_schema(df, name)

        results.append(schema)
        results.append(rule_not_empty(df, name))

        if not schema["passed"] or df.empty:
            continue

        for rule in rules:
            try:
                results.append(rule(df, name))
            except Exception as exc:
                logger.exception(
                    "DQ rule %s failed on %s",
                    rule.__name__,
                    name,
                )
                results.append(
                    result(
                        rule.__name__,
                        "Ошибка выполнения правила",
                        name,
                        False,
                        None,
                        None,
                        details={"error": str(exc)},
                    )
                )

    train = datasets["train"]
    test = datasets["test"]

    valid_splits = (
        not train.empty
        and not test.empty
        and all(
            col in df.columns
            for df in (train, test)
            for col in COLUMNS
        )
    )

    if valid_splits:
        results.extend([
            rule_temporal_split(train, test),

            rule_cold_start(
                train,
                test,
                "user_id",
                "cold_start_users",
                DQ_RULES["cold_start_users_max"],
            ),

            rule_cold_start(
                train,
                test,
                "item_id",
                "cold_start_items",
                DQ_RULES["cold_start_items_max"],
            ),
        ])

    logger.info(
        "DQ completed: %d rules, %d failed",
        len(results),
        sum(not r["passed"] for r in results),
    )

    return results
