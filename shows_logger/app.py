import json
import logging
import math
import os
import time
from datetime import datetime, timezone

import psycopg2
import redis
from confluent_kafka import Consumer, KafkaError
from prometheus_client import Counter, Histogram, Summary, start_http_server
from psycopg2.extras import execute_values

KAFKA_CONFIG = {
    "interactions": os.getenv("KAFKA_INTERACTIONS_TOPIC", "logs.shows"),
    "bootstrap_servers": os.getenv("BOOTSTRAP_SERVERS", "kafka:9092"),
    # Оставляем текущую группу, чтобы не переигрывать старый Kafka-лог.
    "group": os.getenv("KAFKA_WORKER_GROUP", "demo-recommendation-worker"),
}

DB_CONFIG = {
    "dbname": os.getenv("POSTGRES_DB", "recommendations"),
    "user": os.getenv("POSTGRES_USER", "postgres"),
    "password": os.getenv("POSTGRES_PASSWORD", "123456"),
    "host": os.getenv("POSTGRES_HOST", "database"),
    "port": os.getenv("POSTGRES_PORT", "5432"),
}

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
HISTORY_DAYS = int(os.getenv("HISTORY_DAYS", "30"))
HISTORY_SECONDS = HISTORY_DAYS * 24 * 60 * 60
KEY_TTL_SECONDS = HISTORY_SECONDS + 86400
METRICS_PORT = int(os.getenv("METRICS_PORT", "8001"))

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    handlers=[logging.FileHandler("/app/logs/service.log"), logging.StreamHandler()],
)
logger = logging.getLogger(__name__)

PROCESSING_TIME = Summary("logger_processing_time", "Время обработки события")
LOGGER_WRITE_TOTAL = Counter("logger_write_total", "Количество обработанных сообщений")
LOGGER_WRITE_HISTOGRAM = Histogram(
    "rec_write_score",
    "Распределение скоров выдачи",
    buckets=[i / 50 for i in range(51)],
)
LOGGER_CLICK_TOTAL = Counter("logger_click_total", "Число записанных кликов")
LOGGER_FAVORITE_TOTAL = Counter("logger_favorite_total", "Число добавлений в избранное")
LOGGER_SHOW_TOTAL = Counter("logger_show_total", "Число записанных показов")


def parse_event_time(raw) -> datetime:
    """Получает UTC datetime из ISO 8601 или Unix timestamp."""
    if isinstance(raw, (int, float)):
        event_dt = datetime.fromtimestamp(raw, tz=timezone.utc)
    elif isinstance(raw, str):
        event_dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        if event_dt.tzinfo is None:
            event_dt = event_dt.replace(tzinfo=timezone.utc)
    else:
        raise ValueError(f"Invalid event datetime: {raw!r}")
    return event_dt.astimezone(timezone.utc)


def normalize_events(payload: dict) -> list[dict]:
    """Поддерживает старый batch из Rec Service и одиночные события UI."""
    user_id = int(payload["user_id"])
    if user_id < 0:
        raise ValueError("user_id must be non-negative")

    if "item_ids" in payload:
        item_ids = payload["item_ids"]
        times = payload["timestamp"]
        scores = payload["scores"]
        if not (len(item_ids) == len(times) == len(scores)):
            raise ValueError("item_ids/timestamp/scores have different lengths")
        source = [
            {
                "item_id": item_id,
                "last_watch_dt": ts,
                "label": payload.get("label", 0),
                "score": score,
                "model_version": payload.get("model_version"),
            }
            for item_id, ts, score in zip(item_ids, times, scores)
        ]
    else:
        source = [payload]

    events = []
    for item in source:
        item_id = int(item["item_id"])
        label = int(item["label"])
        if item_id < 0 or label not in (0, 1, 2):
            raise ValueError(f"Invalid event: item_id={item_id} label={label}")
        score = item.get("score")
        if score is not None:
            score = float(score)
            if not math.isfinite(score):
                score = None
        events.append(
            {
                "user_id": user_id,
                "item_id": item_id,
                "label": label,
                "last_watch_dt": parse_event_time(item["last_watch_dt"]),
                "score": score,
                "model_version": item.get("model_version"),
            }
        )
    return events


class ProcessingInteractionsService:
    def __init__(self):
        self.consumer = Consumer(
            {
                "bootstrap.servers": KAFKA_CONFIG["bootstrap_servers"],
                "group.id": KAFKA_CONFIG["group"],
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,
            }
        )
        self.consumer.subscribe([KAFKA_CONFIG["interactions"]])

        self.redis_client = redis.Redis.from_url(
            REDIS_URL,
            decode_responses=True,
            socket_connect_timeout=2,
            socket_timeout=2,
        )
        self.redis_client.ping()
        self.conn = psycopg2.connect(**DB_CONFIG)
        start_http_server(METRICS_PORT)

    @PROCESSING_TIME.time()
    def _process_message(self, message):
        data = json.loads(message.value().decode("utf-8"))
        events = normalize_events(data)
        if not events:
            return

        interaction_rows = [
            (
                event["user_id"],
                event["item_id"],
                event["last_watch_dt"].replace(tzinfo=None),  # UTC, TIMESTAMP WITHOUT TZ
                event["label"],
            )
            for event in events
        ]

        shows = [event for event in events if event["label"] == 0]
        clicks = [event for event in events if event["label"] == 1]
        favorites = [event for event in events if event["label"] == 2]
        rec_log_rows = [
            (
                event["user_id"],
                event["item_id"],
                event["score"],
                event["last_watch_dt"],  # UTC aware, TIMESTAMPTZ
                event["model_version"],
            )
            for event in shows
        ]

        # Атомарно пишем interactions + rec_logs для показов.
        with self.conn:
            with self.conn.cursor() as cur:
                execute_values(
                    cur,
                    """INSERT INTO interactions
                       (user_id, item_id, last_watch_dt, label)
                       VALUES %s""",
                    interaction_rows,
                    page_size=1000,
                )
                if rec_log_rows:
                    execute_values(
                        cur,
                        """INSERT INTO rec_logs
                           (user_id, item_id, score, timestamp, model_version)
                           VALUES %s""",
                        rec_log_rows,
                        page_size=1000,
                    )

        # И показы, и клики обновляют историю seen:user:*.
        for event in events:
            self.add_interaction(
                event["user_id"],
                event["item_id"],
                event["last_watch_dt"].timestamp(),
            )

        LOGGER_WRITE_TOTAL.inc()
        if shows:
            LOGGER_SHOW_TOTAL.inc(len(shows))
        if clicks:
            LOGGER_CLICK_TOTAL.inc(len(clicks))
        if favorites:
            LOGGER_FAVORITE_TOTAL.inc(len(favorites))
        for event in shows:
            if event["score"] is not None:
                LOGGER_WRITE_HISTOGRAM.observe(event["score"])

        logger.info(
            "Events stored: user=%s shows=%s clicks=%s favorites=%s",
            events[0]["user_id"], len(shows), len(clicks), len(favorites),
        )

    def process_messages(self):
        while True:
            message = self.consumer.poll(1.0)
            if message is None:
                time.sleep(0.2)
                continue
            if message.error():
                if message.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise RuntimeError(f"Kafka error: {message.error()}")

            # При ошибке не подтверждаем Kafka offset: можно повторить после рестарта.
            self._process_message(message)
            self.consumer.commit(message=message, asynchronous=False)

    def add_interaction(self, user_id: int, item_id: int, timestamp: float) -> None:
        now = int(time.time())
        ts = int(timestamp)
        cutoff = now - HISTORY_SECONDS
        key = f"seen:user:{user_id}"

        with self.redis_client.pipeline(transaction=True) as pipe:
            pipe.zadd(key, {str(item_id): ts}, gt=True)
            pipe.zremrangebyscore(key, "-inf", cutoff)
            pipe.expire(key, KEY_TTL_SECONDS)
            pipe.execute()

    def close(self):
        self.consumer.close()
        self.conn.close()
        self.redis_client.close()


if __name__ == "__main__":
    logger.info("Starting Processing logs service...")
    service = ProcessingInteractionsService()
    try:
        service.process_messages()
    except KeyboardInterrupt:
        logger.info("Service stopped by user")
    except Exception:
        logger.exception("Shows logger failed, leaving uncommitted Kafka message")
        raise
    finally:
        service.close()
