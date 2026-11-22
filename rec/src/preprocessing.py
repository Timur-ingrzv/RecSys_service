from typing import List 
import time 
import os
import pandas as pd
import pickle

HISTORY_DAYS = int(os.getenv('HISTORY_DAYS', 30))
HISTORY_SECONDS = HISTORY_DAYS * 24 * 60 * 60
def get_history(redis_client, user_id: int) -> List[int]:
    """Возвращает историю просмотров пользователя по id из базы данных"""
    cutoff = int(time.time()) - HISTORY_SECONDS
    
    items = redis_client.zrangebyscore(
        f"seen:user:{user_id}",
        f"({cutoff}",
        "+inf",
    )
    return [int(item) for item in items]

def preprocess_data(data, encoder_path, mode='train'):
    data['last_watch_dt'] = (pd.to_datetime(data['last_watch_dt']) - pd.to_datetime(data['last_watch_dt']).min())
    data['last_watch_dt'] = data.last_watch_dt.apply(lambda x: int(str(x).split()[0]))

    if mode == 'train':
        data = data.loc[(data.last_watch_dt < 160-7) & (data.last_watch_dt >= 160-7-45)].copy()
        most_pop_items = data.groupby('item_id', as_index=False).agg(popularity=('user_id', 'count')).sort_values('popularity', ascending=False)
        data = data[data.item_id.isin(most_pop_items.iloc[:7000, :]['item_id'])]

    if mode == 'train':
        encoded_data, encoders = df_encode_train(data)
        with open(encoder_path, 'wb') as f:
            pickle.dump(encoders, f, protocol=pickle.HIGHEST_PROTOCOL)
    else:
        with open(encoder_path, 'rb') as f:
            encoders = pickle.load(f)
        encoded_data = df_encode_test(data, encoders)

    return encoded_data


def df_encode_train(df):
    item2id = {k.item():v for v, k in enumerate(df.item_id.unique())}
    user2id = {k.item():v for v, k in enumerate(df.user_id.unique())}

    id2item = {k:v for v, k in item2id.items()}
    id2user = {k:v for v, k in user2id.items()}

    df['user_id'] = df.user_id.apply(lambda x: user2id[x])
    df['item_id'] = df.item_id.apply(lambda x: item2id[x])
    return df, {"item2id": item2id, "id2item": id2item,
                "user2id": user2id, "id2user": id2user} 

def df_encode_test(df, encoders):
    return df
