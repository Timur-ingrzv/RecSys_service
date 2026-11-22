import json
import logging
import os
import threading
import uuid
from concurrent.futures import Future, TimeoutError as FutureTimeout
from contextlib import asynccontextmanager
from pathlib import Path

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer
from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse
from pydantic import BaseModel, Field

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
logger = logging.getLogger(__name__)

KAFKA_CONFIG = {
    "request_topic": os.getenv("KAFKA_REQUEST_RECS_TOPIC", "recommendation.requests"),
    "response_topic": os.getenv("KAFKA_RESPONSE_RECS_TOPIC", "recommendation.responses"),
    "bootstrap_servers": os.getenv("BOOTSTRAP_SERVERS", "kafka:9092"),
    "ui_group": os.getenv("KAFKA_UI_GROUP", "ui_group"),
}

pending: dict[str, Future] = {}
pending_lock = threading.Lock()
ready = threading.Event()
stop = threading.Event()
producer: Producer | None = None


def listen_for_responses():
    # Отдельная группа для экземпляра UI: ответы не потеряются из-за другого экземпляра
    # с тем же consumer group. Для большого масштаба лучше reply-to routing.
    group_id = f"{KAFKA_CONFIG['ui_group']}-{uuid.uuid4().hex}"
    consumer = Consumer({
        "bootstrap.servers": KAFKA_CONFIG["bootstrap_servers"],
        "group.id": group_id,
        "auto.offset.reset": "latest",
        "enable.auto.commit": True,
    })
    try:
        consumer.subscribe([KAFKA_CONFIG["response_topic"]])
        while not stop.is_set() and not consumer.assignment():
            consumer.poll(timeout=0.2)
        if stop.is_set():
            return
        ready.set()

        while not stop.is_set():
            msg = consumer.poll(timeout=0.2)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    logger.error("Response consumer: %s", msg.error())
                continue
            try:
                response = json.loads(msg.value().decode("utf-8"))
            except (ValueError, UnicodeDecodeError):
                logger.warning("Invalid response JSON")
                continue

            request_id = response.get("request_id")
            if request_id is None:
                continue
            with pending_lock:
                future = pending.get(request_id)
            if future is not None and not future.done():
                future.set_result(response)
    except Exception:
        logger.exception("Kafka response consumer stopped unexpectedly")
    finally:
        consumer.close()


def poll_producer():
    # Delivery callbacks в confluent-kafka вызываются при poll/flush.
    while not stop.is_set():
        if producer is not None:
            producer.poll(0.1)


@asynccontextmanager
async def lifespan(app: FastAPI):
    global producer
    ready.clear()
    stop.clear()
    producer = Producer({
        "bootstrap.servers": KAFKA_CONFIG["bootstrap_servers"],
        "acks": "all",
        "enable.idempotence": True,
    })
    response_thread = threading.Thread(target=listen_for_responses, daemon=True)
    delivery_thread = threading.Thread(target=poll_producer, daemon=True)
    response_thread.start()
    delivery_thread.start()
    if not ready.wait(timeout=30):
        stop.set()
        raise RuntimeError("Kafka response consumer was not ready")
    try:
        yield
    finally:
        stop.set()
        response_thread.join(timeout=3)
        delivery_thread.join(timeout=3)
        producer.flush(timeout=5)
        producer = None


app = FastAPI(lifespan=lifespan)


class FeedRequest(BaseModel):
    user_id: str = Field(min_length=1, max_length=128)


@app.get("/", response_class=HTMLResponse)
def index():
    return (Path(__file__).parent / "src/index.html").read_text(encoding="utf-8")


@app.post("/api/recommendations")
def recommendations(body: FeedRequest):
    if producer is None:
        raise HTTPException(503, "Kafka producer не инициализирован")

    request_id = str(uuid.uuid4())

    future: Future = Future()

    with pending_lock:
        pending[request_id] = future

    try:
        message = {
            "request_id": request_id,
            "user_id": body.user_id,
        }

        def on_delivery(err, _msg):
            if err is not None:
                with pending_lock:
                    if not future.done():
                        future.set_exception(KafkaException(err))

        producer.produce(
            topic=KAFKA_CONFIG["request_topic"],
            key=body.user_id.encode("utf-8"),
            value=json.dumps(message, ensure_ascii=False).encode("utf-8"),
            on_delivery=on_delivery,
        )

        logger.info(
            "Kafka request: request_id=%s user_id=%s",
            request_id,
            body.user_id,
        )

        try:
            response = future.result(timeout=15)

        except FutureTimeout as exc:
            raise HTTPException(
                504,
                "Rec Service не ответил за 15 секунд"
            ) from exc

        if response.get("error"):
            raise HTTPException(502, str(response["error"]))

        items = response.get("items")

        if not isinstance(items, list):
            raise HTTPException(
                502,
                "Некорректный формат ответа от Rec Service"
            )

        logger.info(
            "Получено %d товаров для user_id=%s",
            len(items),
            body.user_id,
        )

        return {
            "items": items
        }

    except HTTPException:
        raise

    except (KafkaException, BufferError) as exc:
        raise HTTPException(503, f"Kafka error: {exc}") from exc

    except Exception as exc:
        logger.exception("Recommendation request failed")
        raise HTTPException(503, f"Ошибка Rec Service: {exc}") from exc

    finally:
        with pending_lock:
            pending.pop(request_id, None)
