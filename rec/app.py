import json
import os
import hashlib
import random
import logging
import pandas as pd
import time
from typing import List, Dict
import redis
from src.model import ModelUpdater
from src.preprocessing import get_history
from src.prediction import get_preds

from confluent_kafka import Consumer, Producer, KafkaError, KafkaException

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

        self.interval = 5.0
        #self._lag_stop = threading.Event()
        #self._lag_thread = threading.Thread(
        #    target=self._lag_report,
        #    name='kafka=lag-report',
        #    daemon=True
        #)
        #self._lag_thread.start()

    def _record_model_version(self, model_version):
        if self._seen_model_version is None or self._seen_model_version != model_version:
            #MODEL_VERSION_UPDATES.labels(version=model_version).inc()
            logger.info(
                "Модель сменилась: %s -> %s",
                self._seen_model_version,
                model_version
            )
            self._seen_model_version = model_version


    #@PROCESSING_TIME.time()
    def _process_message(self, message):
        try:
            data = json.loads(message.value().decode('utf-8'))
            user_id = data['user_id']
            history = get_history(self.redis_client, user_id)
            preds = get_preds(user_id, self.model_updater, history)
            # заглушка поменять на отедльный сервис ищущий название и фильтрующий и исправить log_recs
            response = {
                'request_id': data['request_id'],
                'user_id': user_id,
                'items': preds['items'],
                'scores': preds['scores']
            }
            payload = json.dumps(response, ensure_ascii=False).encode("utf-8")
            self.producer.produce(
                KAFKA_CONFIG['response_topic'],
                value=payload
            )
            self.log_recs(response)
            
            #TRANSACTION_COUNT.inc()
            #score = float(prediction['score'].item())
            #FRAUD_SCORE.observe(score)
            #if int(prediction['fraud_flag'].item()) == 1:
            #    self.fraud_transactions += 1
            #self.total_transactions += 1
            #FRAUD_RATIO.set(self.fraud_transactions / self.total_transactions)
            #self._record_model_version(prediction['model_version'].item())
        
        except Exception as e:
            logger.error(f"Error processing message: {e}")

    def log_recs(self, response: Dict):
        now = time.time()
        message = {
            'user_id': int(response['user_id']),
            'item_ids': response['items'],
            'timestamp': [now] * len(response['items']),
            'scores': response['scores']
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
        
        topic = KAFKA_CONFIG['scoring_topic']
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
                #UNPROCESSED_MESSAGES.labels(
                #    topic=topic, partition=str(tp.partition)).set(lag)
                #total_lag += lag

            except Exception as e:
                logger.warning(
                    'Failed to get lag for %s: %s', 
                    str(tp.partition), e
                )
        #UNPROCESSED_MESSAGES_TOTAL.labels(topic=topic).set(total_lag)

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
        #self._lag_stop.set()
        #if self._lag_thread.is_alive():
        #    self._lag_thread.join(timeout=5)

if __name__ == "__main__":
    logger.info('Starting Kafka ML scoring service...')
    service = ProcessingService()
    try:
        service.process_messages()
    except KeyboardInterrupt:
        logger.info('Service stopped by user')
    finally:
        service.close()

