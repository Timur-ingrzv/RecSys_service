from typing import List, Dict

def get_preds(user_id, model_updater, history: List[int]) -> Dict:
    model, version = model_updater._current_model()
    items, scores = model.get_preds(history, topn=5) # уже декодированные айтемы
    return {
        'items': items,
        'scores': scores.tolist(),
        'model_version': version
    }