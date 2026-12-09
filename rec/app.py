import json
import os
import hashlib
import random
import logging
import threading
import pandas as pd
import time
from typing import List, Dict
import redis
from prometheus_client import Counter, Gauge, Histogram, Summary, start_http_server
from confluent_kafka import Consumer, Producer, KafkaError, KafkaException

from src.model import ModelUpdater
from src.preprocessing import get_history
from src.prediction import get_preds

KAFKA_CONFIG = {
    "request_topic": os.getenv("KAFKA_REQUEST_RECS_TOPIC", "recommendation.requests"),
    "response_topic": os.getenv("KAFKA_RESPONSE_RECS_TOPIC", "recommendation.raw"),
    "logs_topic": os.getenv("KAFKA_SHOWS_TOPIC", "logs.shows"),
    "bootstrap_servers": os.getenv("BOOTSTRAP_SERVERS", "kafka:9092"),
    "group": os.getenv("KAFKA_WORKER_GROUP", "demo-recommendation-worker")
}

REDIS_URL = os.getenv('REDIS_URL', 'redis://localhost:6379/0')

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('/app/logs/service.log'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

PROCESSING_TIME = Summary(
    'rec_processing_time',
    'Время обработки одного запроса'
)
REC_COUNT = Counter(
    'rec_processing_total',
    'Общее количество обработанных запросов'
)
REC_COLD_START = Counter(
    'rec_processing_cold_start',
    'Общее количество холодных пользователей (< 10) интеракций)'
)
REC_SCORE = Histogram(
    'rec_processing_score',
    'Распределение скоров рекомендаций',
    buckets=[i / 50.0 for i in range(51)]
)
MODEL_VERSION_UPDATES = Counter(
    'model_version_updates_total',
    'Смена версии модели',
    ['version'],
)
UNPROCESSED_MESSAGES = Gauge(
    'rec_queries_unprocessed',
    'Количество необработанных сообщений в топике запросов по партициям',
    ['topic', 'partition']
)
UNPROCESSED_MESSAGES_TOTAL = Gauge(
    'rec_queries_unprocessed_total',
    'Общее количество необработанных сообщений в топике запросов',
    ['topic']
)

METRICS_PORT = int(os.getenv("METRICS_PORT", "8002"))

class ProcessingService:
    def __init__(self):
        self.consumer = Consumer({
            'bootstrap.servers': KAFKA_CONFIG['bootstrap_servers'],
            'group.id': KAFKA_CONFIG['group'],
            'auto.offset.reset': 'earliest'
        })
        self.producer = Producer({
            'bootstrap.servers': KAFKA_CONFIG['bootstrap_servers']
        })

        self.consumer.subscribe([KAFKA_CONFIG['request_topic']])

        self.model_updater = ModelUpdater()

        self.total_transactions = 0
        self.fraud_transactions = 0
        self._seen_model_version = None

        self.redis_client = redis.Redis.from_url(
            REDIS_URL,
            decode_responses=True,
            socket_connect_timeout=2,
            socket_timeout=2,
        )
        self.redis_client.ping()

        start_http_server(METRICS_PORT)

        self._seen_model_version = 'initial'

        self.interval = 5.0
        self._lag_stop = threading.Event()
        self._lag_thread = threading.Thread(
            target=self._lag_report,
            name='kafka=lag-report',
            daemon=True
        )
        self._lag_thread.start()

    def _record_model_version(self, model_version):
        if self._seen_model_version is None or self._seen_model_version != model_version:
            MODEL_VERSION_UPDATES.labels(version=model_version).inc()
            logger.info(
                "Модель сменилась: %s -> %s",
                self._seen_model_version,
                model_version
            )
            self._seen_model_version = model_version


    @PROCESSING_TIME.time()
    def _process_message(self, message):
        try:
            data = json.loads(message.value().decode('utf-8'))
            user_id = data['user_id']
            history = get_history(self.redis_client, user_id)
            if len(history) < 10:
                REC_COLD_START.inc()
            preds = get_preds(user_id, self.model_updater, history, self.redis_client)
           
            response = {
                'request_id': data['request_id'],
                'user_id': user_id,
                'items': preds['items'],
                'scores': preds['scores'],
                'model_version': preds['model_version']
            }
            payload = json.dumps(response, ensure_ascii=False).encode("utf-8")
            self.producer.produce(
                KAFKA_CONFIG['response_topic'],
                value=payload
            )
            self.log_recs(response)
            
            REC_COUNT.inc()
            for score in preds['scores']:
                REC_SCORE.observe(score)
            if not preds['model_version'].startswith('fallback_popularity'):
                self._record_model_version(preds['model_version'])
        
        except Exception as e:
            logger.error(f"Error processing message: {e}")

    def log_recs(self, response: Dict):
        now = time.time()
        message = {
            'user_id': int(response['user_id']),
            'item_ids': response['items'],
            'timestamp': [now] * len(response['items']),
            'scores': response['scores'],
            'model_version': response['model_version'],
            'label': 0,
        }
        payload = json.dumps(message, ensure_ascii=False).encode("utf-8")
        self.producer.produce(
            KAFKA_CONFIG['logs_topic'],
            value=payload
        )

    def process_messages(self):
        while True:
            message = self.consumer.poll(1.0)
            if not message:
                time.sleep(0.2)
                continue
            if message.error():
                logger.error(f"Kafka error: {message.error()}")
                continue
            self._process_message(message)

    def _update_lag(self):
        assignment = self.consumer.assignment()
        if not assignment:
            return 
        
        topic = KAFKA_CONFIG['request_topic']
        total_lag = 0
        for tp in assignment:
            try:
                low, high = self.consumer.get_watermark_offsets(
                    tp, timeout=1.0, cached=False
                )

                position = self.consumer.position([tp])
                if position[0].offset < 0:
                    continue
                lag = max(high - position[0].offset, 0)
                UNPROCESSED_MESSAGES.labels(
                    topic=topic, partition=str(tp.partition)).set(lag)
                total_lag += lag

            except Exception as e:
                logger.warning(
                    'Failed to get lag for %s: %s', 
                    str(tp.partition), e
                )
        UNPROCESSED_MESSAGES_TOTAL.labels(topic=topic).set(total_lag)

    def _lag_report(self):
        while not self._lag_stop.is_set():
            try:
                self._update_lag()
            except Exception as e:
                logger.error('Lag report error: %s', e)
            self._lag_stop.wait(self.interval)

    def close(self):
        self.consumer.close()
        self.producer.flush(timeout=10)
        self._lag_stop.set()
        if self._lag_thread.is_alive():
            self._lag_thread.join(timeout=5)

if __name__ == "__main__":
    logger.info('Starting Kafka ML recommendation service...')
    service = ProcessingService()
    try:
        service.process_messages()
    except KeyboardInterrupt:
        logger.info('Service stopped by user')
    finally:
        service.close()

