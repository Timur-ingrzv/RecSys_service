from scipy import sparse as sps
import numpy as np 
from pathlib import Path
import os
import joblib
import pickle
import logging 
logger = logging.getLogger(__name__)
MODELS_DIR = Path(os.getenv('MODELS_DIR', 'models/'))

class RecModel:
    def __init__(self):
        self.W = None
        self.encoders = None

    def get_preds(self, history, topn=20):
        user_vec = np.zeros(len(self.encoders['item2id']))
        encoded_items = [self.encoders['item2id'][el] for el in history if el in self.encoders['item2id']]
        user_vec[encoded_items] = 1.
        user_vec = sps.csr_matrix(user_vec)
        preds = np.asarray(user_vec.dot(self.W)).ravel()
        preds[encoded_items] = -np.inf
        ranks = np.argsort(-preds)[:topn]
        recs_items = [self.encoders['id2item'][idx] for idx in ranks]
        scores = preds[ranks]
        return recs_items, scores

    def _fit_ease(self, X, reg_weight=1000):
        P = X.T @ X
        P += reg_weight * sps.identity(X.shape[1])
        P = P.todense()
        P = np.linalg.inv(P)
        B = -P / np.diag(P)
        np.fill_diagonal(B, 0.)
        self.W = B

    def save(self, path: str):
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(path.suffix + ".tmp")
        with open(tmp, "wb") as f:
            pickle.dump(
                {"W": self.W, "encoders": self.encoders},
                f, protocol=pickle.HIGHEST_PROTOCOL,
            )
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)

    @classmethod
    def load(cls, path: str) -> "RecModel":
        with open(path, "rb") as f:
            data = pickle.load(f)
        m = cls()
        m.W = data["W"]
        m.encoders = data["encoders"]
        if m.W is not None and m.encoders is not None:
            n_items = len(m.encoders["item2id"])
            if m.W.shape[1] != n_items:
                raise ValueError(
                    f"W.shape[1]={m.W.shape[1]} != n_items={n_items}; "
                    "файл битый или от другой версии данных"
                )
        return m

class ModelUpdater:
    def __init__(self):
        MODELS_DIR.mkdir(parents=True, exist_ok=True)
        latest = MODELS_DIR / "latest.txt"
        if not latest.exists() or not latest.read_text(encoding="utf-8").strip():
            dest = self._model_path("initial")
            if not dest.exists():
                raise FileNotFoundError(
                    "Initial model doesn't exist"
                )
            latest.write_text("initial\n", encoding="utf-8")

        self.current_version = self._read_latest_version()
        self.model = self._load_model(self.current_version)
        
    def _model_path(self, version: str) -> Path:
        return MODELS_DIR / f"model_{version}.pkl"

    def _read_latest_version(self) -> str:
        version = (MODELS_DIR / 'latest.txt').read_text(encoding='utf-8').strip()
        if not version:
            raise RuntimeError('No model pointer in latest.txt')
        return version

    def _load_model(self, version):
        path = self._model_path(version)
        if not path.exists():
            raise FileNotFoundError(f"Model file not found: {path}")
        return RecModel.load(path)

    def _current_model(self):
        version = self._read_latest_version()
        logger.info(f'mu/curversion: {self.current_version}')
        logger.info(f'mu/version: {version}')
        if version != self.current_version:
            self.model = self._load_model(version)
            self.current_version = version
        return self.model, self.current_version

