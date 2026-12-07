from typing import List, Optional
import numpy as np

def ap_metric(
    gt_items: List[int],
    predictions: List[int],
    topn: Optional[int]=None
):
    ### your code here
    if not topn:
        topn = len(predictions)

    r_preds = np.isin(predictions[:topn], gt_items).astype(int)
    p_k = np.cumsum(r_preds) / np.arange(1, topn+1)

    ap_k = np.sum(r_preds * p_k) / min(topn, len(gt_items))
    return ap_k

def rr_metric(
    gt_items: List[int],
    predictions: List[int],
    topn: Optional[int]=None
):
    ### your code here
    if not topn:
        topn = len(predictions)

    r_preds = np.isin(predictions[:topn], gt_items).astype(int)
    if np.where(r_preds == 1)[0].shape[0] > 0:
        rank_k = np.where(r_preds == 1)[0][0] + 1
        rr_k = 1 / rank_k
    else:
        rr_k = 0 # случай несуществования релевантного айтема в topn

    return rr_k

def hr_metric(
    gt_items: List[int],
    predictions: List[int],
    topn: Optional[int]=None
):
    r_preds = np.isin(predictions[:topn], gt_items).astype(int)
    return (np.any(r_preds) > 0).astype(int)

def ndcg_metric(
    gt_items: List[int],
    predictions: List[int],
    topn: Optional[int] = None
):
    if topn is None:
        topn = len(predictions)

    r_preds = np.isin(predictions[:topn], gt_items).astype(int)

    dcg = np.sum(
        r_preds / np.log2(np.arange(2, len(r_preds) + 2))
    )

    idcg = np.sum(
        1 / np.log2(np.arange(2, min(topn, len(gt_items)) + 2))
    )

    return dcg / idcg if idcg > 0 else 0.0

def evaluate_recommender(df, model_preds='preds', gt_col='test_interactions', k=5):

    metric_values = []
    for idx, row in df.iterrows():
        gt_items = row[gt_col]
        predictions = row[model_preds]

        ap = ap_metric(gt_items, predictions, topn=k)
        rr = rr_metric(gt_items, predictions, topn=k)
        hr = hr_metric(gt_items, predictions, topn=k)
        ndcg = ndcg_metric(gt_items, predictions, topn=k)

        metric_values.append((ap, rr, hr, ndcg))

    return {f'map@{k}': np.mean([x[0] for x in metric_values]).item(),
            f'mrr@{k}': np.mean([x[1] for x in metric_values]).item(),
            f'hr@{k}': np.mean([x[2] for x in metric_values]).item(),
            f'ndcg@{k}': np.mean([x[3] for x in metric_values]).item()}