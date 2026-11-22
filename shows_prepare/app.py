
import json
import os
import logging

import psycopg2
from confluent_kafka import Consumer, Producer, KafkaException


KAFKA_CONFIG = {
    "recs_raw": os.getenv(
        "KAFKA_RAW_RECS_TOPIC",
        "recommendation.raw"
    ),
    "response_topic": os.getenv(
        "KAFKA_RESPONSE_RECS_TOPIC",
        "recommendation.responses"
    ),
    "bootstrap_servers": os.getenv(
        "BOOTSTRAP_SERVERS",
        "kafka:9092"
    ),
    "group": os.getenv(
        "KAFKA_WORKER_GROUP",
        "preprocessing-recommendations-worker"
    )
}

DB_CONFIG = {
    "dbname": os.getenv("POSTGRES_DB", "recommendations"),
    "user": os.getenv("POSTGRES_USER", "postgres"),
    "password": os.getenv("POSTGRES_PASSWORD", "123456"),
    "host": os.getenv("POSTGRES_HOST", "database"),
    "port": os.getenv("POSTGRES_PORT", "5432"),
}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)

logger = logging.getLogger(__name__)


class PreprocessingRecsService:

    def __init__(self):

        self.consumer = Consumer({
            "bootstrap.servers": KAFKA_CONFIG["bootstrap_servers"],
            "group.id": KAFKA_CONFIG["group"],
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        })

        self.consumer.subscribe([
            KAFKA_CONFIG["recs_raw"]
        ])

        self.producer = Producer({
            "bootstrap.servers": KAFKA_CONFIG["bootstrap_servers"],
            "acks": "all",
        })

        self.conn = psycopg2.connect(**DB_CONFIG)
        self.conn.autocommit = True

        logger.info("Connected to PostgreSQL and Kafka")

    def get_item_names(
        self,
        item_ids: list[int]
    ) -> list[dict]:
        """
        Получает названия товаров из PostgreSQL.

        Возвращает:
        [
            {"id": 101, "name": "Название 1"},
            {"id": 205, "name": "Название 2"}
        ]

        Порядок сохраняется.
        """

        if not item_ids:
            return []

        item_ids = [int(item_id) for item_id in item_ids]

        query = """
            SELECT item_id, item_name
            FROM items
            WHERE item_id = ANY(%s)
        """

        with self.conn.cursor() as cur:
            cur.execute(query, (item_ids,))
            rows = cur.fetchall()

        # Создаём отображение item_id -> item_name
        item_names = {
            int(item_id): item_name
            for item_id, item_name in rows
        }

        # Восстанавливаем порядок рекомендаций
        result = [
            {
                "id": item_id,
                "name": item_names.get(item_id)
            }
            for item_id in item_ids
        ]

        return result

    def _process_message(self, message):

        data = json.loads(
            message.value().decode("utf-8")
        )

        user_id = int(data["user_id"])
        item_ids = data["items"]
        request_id = data["request_id"]

        # Получаем названия всех рекомендованных товаров
        items = self.get_item_names(item_ids)

        logger.info(
            "User %s: enriched %s items",
            user_id,
            len(items)
        )

        response = {
            "request_id": request_id,
            "user_id": user_id,
            "items": items,
        }

        payload = json.dumps(
            response,
            ensure_ascii=False
        ).encode("utf-8")

        delivery_errors = []

        def on_delivery(err, _msg):
            if err is not None:
                delivery_errors.append(str(err))

        self.producer.produce(
            topic=KAFKA_CONFIG["response_topic"],
            key=str(user_id).encode("utf-8"),
            value=payload,
            on_delivery=on_delivery,
        )

        # Для простой реализации ждём доставки ответа.
        remaining = self.producer.flush(timeout=10)

        if remaining or delivery_errors:
            raise RuntimeError(
                f"Kafka response delivery failed: {delivery_errors}"
            )

        # Подтверждаем входное сообщение только после
        # успешной отправки обработанного ответа.
        self.consumer.commit(
            message=message,
            asynchronous=False
        )

        logger.info(
            "Response sent: request_id=%s, items=%s",
            request_id,
            len(items)
        )

    def process_messages(self):

        while True:
            message = self.consumer.poll(1.0)

            if message is None:
                continue

            if message.error():
                logger.error("Kafka error: %s", message.error())
                raise KafkaException(message.error())

            # При ошибке прекращаем обработку:
            # сообщение не подтверждено и может быть
            # обработано повторно после перезапуска.
            self._process_message(message)

    def close(self):
        self.consumer.close()
        self.producer.flush(timeout=10)
        self.conn.close()


if __name__ == "__main__":
    logger.info("Starting Preprocessing Recs Service")
    service = PreprocessingRecsService()

    try:
        service.process_messages()

    except KeyboardInterrupt:
        logger.info("Service stopped by user")

    except Exception:
        logger.exception("Preprocessing service failed")
        raise

    finally:
        service.close()
