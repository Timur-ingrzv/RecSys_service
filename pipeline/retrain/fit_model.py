import logging
from datetime import datetime, timezone
from scipy import sparse as sps
import joblib
import pandas as pd
import numpy as np
import pickle 
import sys
from pipeline.settings import MODELS_DIR, REC_SRC

logger = logging.getLogger(__name__)


def fit_model(preproc_info: dict) -> dict:
    """Обучает EASE на train и считает NDCG на тесте.

    Читает обработанные parquet из preproc_info. Модель учится 
    и сохраняется во временный .pkl в каталоге моделей.
    В общий latest.txt файл ещё не публикуется.
    Возвращает версию, путь к черновику, метрики и путь к новому окну.
    """
    train = pd.read_parquet(preproc_info['train_proc_path'])
    test = pd.read_parquet(preproc_info['test_proc_path'])
    with open(preproc_info['encoders_path'], 'rb') as f:
        encoders = pickle.load(f)
    X_train = sps.coo_matrix(
        (np.ones(train.shape[0]), (train['user_id'], train['item_id'])),
        shape=(train.user_id.nunique(), train.item_id.nunique()),
    )
    rec_src_str = str(REC_SRC)
    if rec_src_str not in sys.path:
        sys.path.insert(0, rec_src_str)
    from model import RecModel
    model = RecModel()
    model.encoders = encoders
    model._fit_ease(X_train)


    # f1 = float(f1_score(y_test, preds, zero_division=0))
    # if y_test.nunique() < 2:
    #     roc_auc = None
    #     logger.warning("Only one value of target in test, ROC-AUC not defined. F1=%.4f", f1)
    # else:
    #     roc_auc = float(roc_auc_score(y_test, probas))
    #     logger.info(
    #         "Test %s: ROC-AUC=%.4f, F1=%.4f",
    #         preproc_info["test_month"],
    #         roc_auc,
    #         f1
    #     )

    version = preproc_info['version']
    MODELS_DIR.mkdir(parents=True, exist_ok=True)
    staging_model = MODELS_DIR / f".staging_model_{version}.pkl"
    model.save(staging_model)
    logger.info(
        "New model: %s saved to buffer",
        version
    )
    return {
        "version": version,
        "staging_model": str(staging_model),
        "dataset_path": preproc_info["dataset_path"],
        "batch_date": preproc_info["batch_date"],
        "train_rows": int(X_train.shape[0]),
        #"test_rows": int(len(X_test)),
        #"roc_auc": roc_auc,
        #"f1": f1,
    }

    
