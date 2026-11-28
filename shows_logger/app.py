import json
import os
import logging
import time
import redis
import psycopg2 
from psycopg2.extras import execute_values
from datetime import datetime, timezone

from confluent_kafka import Consumer, Producer, KafkaError, KafkaException
from prometheus_client import Counter, Gauge, Histogram, Summary, start_http_server

KAFKA_CONFIG = {
    "interactions": os.getenv("KAFKA_INTERACTIONS_TOPIC", "logs.shows"),
    "bootstrap_servers": os.getenv("BOOTSTRAP_SERVERS", "kafka:9092"),
    "group": os.getenv("KAFKA_WORKER_GROUP", "demo-recommendation-worker")
}

DB_CONFIG = {
    "dbname": os.getenv("POSTGRES_DB", "recommedations"),
    "user": os.getenv("POSTGRES_USER", "postgres"),
    "password": os.getenv("POSTGRES_PASSWORD", "123456"),
    "host": os.getenv("POSTGRES_HOST", "database"),
    "port": os.getenv("POSTGRES_PORT", "5432"),
}

REDIS_URL = os.getenv('REDIS_URL', 'redis://localhost:6379/0')
HISTORY_DAYS = int(os.getenv("HISTORY_DAYS", 30))
HISTORY_SECONDS = HISTORY_DAYS * 24 * 60 * 60
KEY_TTL_SECONDS = HISTORY_SECONDS + 86400

METRICS_PORT = int(os.getenv("METRICS_PORT", "8001"))

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('/app/logs/service.log'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

SCORE_BUCKETS = [i/50 for i in range(51)]
PROCESSING_TIME = Summary(
    "logger_processing_time",
    "Время записи результата выдачи в БД"
)
LOGGER_WRITE_TOTAL = Counter(
    "logger_write_total",
    "Количество записанных результатов"
)
LOGGER_WRITE_HISTOGRAM = Histogram(
    'rec_write_score',
    'Распределение записанных скоров',
    buckets=SCORE_BUCKETS,
)

class ProcessingInteractionsService:
    def __init__(self):
        self.consumer = Consumer({
            'bootstrap.servers': KAFKA_CONFIG['bootstrap_servers'],
            'group.id': KAFKA_CONFIG['group'],
            'auto.offset.reset': 'earliest'
        })
        self.consumer.subscribe([KAFKA_CONFIG['interactions']])

        self.redis_client = redis.Redis.from_url(
            REDIS_URL,
            decode_responses=True,
            socket_connect_timeout=2,
            socket_timeout=2,
        )
        self.redis_client.ping()

        start_http_server(METRICS_PORT)

        self.conn = psycopg2.connect(**DB_CONFIG)
        self.conn.autocommit = True
        self.cursor = self.conn.cursor()

    @PROCESSING_TIME.time()
    def _process_message(self, message):
        try:
            data = json.loads(message.value().decode('utf-8'))
            user_id = data['user_id']
            item_ids = data['item_ids']
            timestamps = data['timestamp']
            for item_id, timestamp in zip(item_ids, timestamps):
                self.add_interaction(user_id, item_id, timestamp)
                logger.info('history added to storage')
            self.send_to_database(data)
        
        except Exception as e:
            logger.error(f"Error processing message: {e}")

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

    def send_to_database(self, data):
        user_ids = [data['user_id']] * len(data['item_ids'])
        model_versions = [data['model_version']] * len(data['item_ids'])
        timestamps = [
            datetime.fromtimestamp(timestamp, tz=timezone.utc) 
            for timestamp in data['timestamp']
        ]
        rows = list(zip(user_ids, data['item_ids'], data['scores'], timestamps, model_versions))
        query = """
            INSERT INTO rec_logs (user_id, item_id, score, timestamp, model_version)
            VALUES %s
        """
        execute_values(self.cursor, query, rows, page_size=1000)

        LOGGER_WRITE_TOTAL.inc()
        for score in data['scores']:
            LOGGER_WRITE_HISTOGRAM.observe(score)

    def add_interaction(
        self,
        user_id: int,
        item_id: int,
        timestamp: int | None = None,
    ) -> None:
        """Сохраняет последнее взаимодействие с товаром."""
        now = int(time.time())
        ts = now if timestamp is None else int(timestamp)
        cutoff = now - HISTORY_SECONDS

        key = self._key(user_id)
    
        with self.redis_client.pipeline(transaction=True) as pipe:
            pipe.zadd(key, {str(item_id): ts}, gt=True)
            pipe.zremrangebyscore(key, "-inf", cutoff)
            pipe.expire(key, KEY_TTL_SECONDS)
            pipe.execute()

    def _key(self, user_id: int):
        return f"seen:user:{user_id}"
    
    def close(self):
        self.consumer.close()
        self.producer.flush(timeout=10)
        #self._lag_stop.set()
        #if self._lag_thread.is_alive():
        #    self._lag_thread.join(timeout=5)

if __name__ == "__main__":
    logger.info('Starting Processing logs service...')
    service = ProcessingInteractionsService()
    try:
        service.process_messages()
    except KeyboardInterrupt:
        logger.info('Service stopped by user')
    finally:
        service.close()

