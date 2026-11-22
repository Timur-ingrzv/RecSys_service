from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

from pipeline.retrain.extract_batch import extract_batch
from pipeline.retrain.fit_model import fit_model
from pipeline.retrain.preprocess_data import preprocess_dataset
from pipeline.retrain.publish_model import publish_model
from pipeline.retrain.slide_window import slide_training_window
from pipeline.retrain.time_train_split import time_train_test_split

@dag(
    dag_id="retrain_model",
    description="Раз в 5 минут сдвигает 3-месячное окно и переобучает LGBMClassifier и encoder",
    schedule="*/5 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=15),
    default_args={"retries": 1, "retry_delay": timedelta(seconds=30)},
    tags=["mlops", "lgbm"],
    doc_md="""
### Переобучение модели

Каждый запуск имитирует новый месяц в проде:
1. Из витрины `labeled_transactions` берётся следующий календарный месяц.
2. Месяц добавляется в датасет из трёх месяцев, самый старый месяц выбрасывается.
3. Train — два более ранних месяца, test — самый свежий.
4. Препроцессинг — `run_preproc` из `fraud_detector/src`.
5. LGBMClassifier обучается, бинарник публикуется в общий каталог моделей.

Указатель месяца в `training_state` сдвигается только после публикации модели.
Если очередного месяца в витрине ещё нет, задачи помечаются как skipped.
Новые месяцы после исторических данных дописывает DAG `supply_labeled_batch`.
    """,
)
def retrain_catboost():
    def c_f():
        print(1)
    """Связывает извлечение месяца, сдвиг окна, split, препроцессинг, обучение и публикацию."""
    extracted = task(c_f, task_id="extract_month_batch")()
    

retrain_catboost()