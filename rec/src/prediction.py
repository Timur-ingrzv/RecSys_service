from typing import List, Dict
import logging 
import numpy as np
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('/app/logs/service.log'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

def get_default_recs(redis_client, history, topn: int = 100) -> list[int]:
    items = redis_client.zrevrange("default/recs", 0, 100)
    processed_items =  [int(i) for i in items if int(i) not in history]
    return processed_items[:topn], np.zeros(topn)

def get_preds(user_id, model_updater, history: List[int], redis_client) -> Dict:
    model, version = model_updater._current_model()
    logger.info(f'get_preds/version: {version}')
    if len(history) >= 10:
        items, scores = model.get_preds(history, topn=5) # уже декодированные айтемы
    else:
        items, scores = get_default_recs(redis_client, history, topn=5)
        version = f'fallback_popularity'
        logger.info('Processed cold user recs')

    return {
        'items': items,
        'scores': scores.tolist(),
        'model_version': version
    }