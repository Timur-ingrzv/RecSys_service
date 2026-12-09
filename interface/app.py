import json
import logging
import os
import threading
import uuid
from datetime import datetime, timezone
from concurrent.futures import Future, TimeoutError as FutureTimeout
from contextlib import asynccontextmanager
from pathlib import Path

import psycopg2
from psycopg2.extras import RealDictCursor
from confluent_kafka import Consumer, KafkaError, KafkaException, Producer
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import HTMLResponse
from pydantic import BaseModel, Field

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

KAFKA_CONFIG = {
    "request_topic": os.getenv("KAFKA_REQUEST_RECS_TOPIC", "recommendation.requests"),
    "response_topic": os.getenv("KAFKA_RESPONSE_RECS_TOPIC", "recommendation.responses"),
    "events_topic": os.getenv("KAFKA_INTERACTIONS_TOPIC", "logs.shows"),
    "bootstrap_servers": os.getenv("BOOTSTRAP_SERVERS", "kafka:9092"),
    "ui_group": os.getenv("KAFKA_UI_GROUP", "ui_group"),
}

DB_CONFIG = {
    "dbname": os.getenv("POSTGRES_DB", "recommendations"),
    "user": os.getenv("POSTGRES_USER", "postgres"),
    "password": os.getenv("POSTGRES_PASSWORD", "123456"),
    "host": os.getenv("POSTGRES_HOST", "database"),
    "port": os.getenv("POSTGRES_PORT", "5432"),
    "connect_timeout": 5,
}

pending: dict[str, Future] = {}
pending_lock = threading.Lock()
ready = threading.Event()
stop = threading.Event()
producer: Producer | None = None


def listen_for_responses():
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


class InteractionRequest(BaseModel):
    user_id: int = Field(ge=0)
    item_id: int = Field(ge=0)


@app.get("/", response_class=HTMLResponse)
def index():
    return (Path(__file__).parent / "src/index.html").read_text(encoding="utf-8")


@app.get("/stats", response_class=HTMLResponse)
def stats_page():
    return (Path(__file__).parent / "src/stats.html").read_text(encoding="utf-8")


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

        logger.info("Kafka request: request_id=%s user_id=%s", request_id, body.user_id)

        try:
            response = future.result(timeout=15)
        except FutureTimeout as exc:
            raise HTTPException(504, "Rec Service не ответил за 15 секунд") from exc

        if response.get("error"):
            raise HTTPException(502, str(response["error"]))

        items = response.get("items")
        if not isinstance(items, list):
            raise HTTPException(502, "Некорректный формат ответа от Rec Service")

        logger.info("Получено %d товаров для user_id=%s", len(items), body.user_id)
        return {"items": items}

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


def publish_interaction(body: InteractionRequest, label: int) -> dict:
    """Публикует действие в Kafka. В PostgreSQL пишет shows_logger."""
    if producer is None:
        raise HTTPException(503, "Kafka producer не инициализирован")

    event = {
        "user_id": body.user_id,
        "item_id": body.item_id,
        "last_watch_dt": datetime.now(timezone.utc).isoformat(),
        "label": label,
    }

    delivered = Future()

    def on_delivery(err, _msg):
        if delivered.done():
            return
        if err is not None:
            delivered.set_exception(KafkaException(err))
        else:
            delivered.set_result(True)

    try:
        producer.produce(
            topic=KAFKA_CONFIG["events_topic"],
            key=str(body.user_id).encode("utf-8"),
            value=json.dumps(event, ensure_ascii=False).encode("utf-8"),
            on_delivery=on_delivery,
        )
        # Delivery callback вызывается из poll_producer().
        delivered.result(timeout=10)
    except FutureTimeout as exc:
        raise HTTPException(504, "Kafka не подтвердила доставку события") from exc
    except (KafkaException, BufferError) as exc:
        raise HTTPException(503, f"Ошибка отправки события в Kafka: {exc}") from exc

    logger.info(
        "Interaction event sent: user_id=%s item_id=%s label=%s",
        body.user_id, body.item_id, label,
    )
    return {"status": "sent", "event": event}


@app.post("/api/interactions/click", status_code=202)
def register_click(body: InteractionRequest):
    return publish_interaction(body, label=1)


@app.post("/api/interactions/favorite", status_code=202)
def register_favorite(body: InteractionRequest):
    return publish_interaction(body, label=2)


# ---- Статистика выдач из PostgreSQL ----

def query_all(sql: str, params: tuple = ()) -> list[dict]:
    conn = None
    try:
        conn = psycopg2.connect(**DB_CONFIG)
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(sql, params)
            return [dict(row) for row in cur.fetchall()]
    except psycopg2.Error as exc:
        logger.exception("Statistics query failed")
        raise HTTPException(503, "Не удалось получить статистику из PostgreSQL") from exc
    finally:
        if conn is not None:
            conn.close()


VERSION_EXPR = "COALESCE(NULLIF(BTRIM(model_version), ''), 'Без версии')"
SCORE_FILTER = "score IS NOT NULL AND score::text NOT IN ('NaN', 'Infinity', '-Infinity')"


@app.get("/api/stats/versions")
def stats_versions():
    rows = query_all(f"""
        SELECT
            {VERSION_EXPR} AS version,
            COUNT(*)::bigint AS shows,
            COUNT(DISTINCT user_id)::bigint AS users,
            AVG(score) FILTER (WHERE {SCORE_FILTER})::double precision AS avg_score
        FROM rec_logs
        GROUP BY 1
        ORDER BY shows DESC, version
    """)
    return {"versions": rows}


@app.get("/api/stats/scores")
def stats_scores(
    version: str = Query(min_length=1, max_length=256),
    bins: int = Query(default=12, ge=2, le=30),
):
    where = f"{VERSION_EXPR} = %s AND {SCORE_FILTER}"
    bounds = query_all(f"""
        SELECT MIN(score) AS min_score, MAX(score) AS max_score, COUNT(*)::bigint AS total
        FROM rec_logs
        WHERE {where}
    """, (version,))[0]

    total = int(bounds["total"])
    if total == 0:
        return {"version": version, "total": 0, "bins": []}

    low, high = bounds["min_score"], bounds["max_score"]
    if low == high:
        return {
            "version": version,
            "total": total,
            "bins": [{"start": float(low), "end": float(high), "count": total}],
        }

    grouped = query_all(f"""
        SELECT
            LEAST(
                %s::integer - 1,
                GREATEST(0, width_bucket(score, %s::numeric, %s::numeric, %s::integer) - 1)
            ) AS bucket,
            COUNT(*)::bigint AS count
        FROM rec_logs
        WHERE {where}
        GROUP BY 1
        ORDER BY 1
    """, (bins, low, high, bins, version))

    counts = {int(row["bucket"]): int(row["count"]) for row in grouped}
    low_float, high_float = float(low), float(high)
    step = (high_float - low_float) / bins
    histogram = [
        {
            "start": low_float + i * step,
            "end": high_float if i == bins - 1 else low_float + (i + 1) * step,
            "count": counts.get(i, 0),
        }
        for i in range(bins)
    ]
    return {"version": version, "total": total, "bins": histogram}


@app.get("/api/stats/top-items")
def stats_top_items(
    version: str = Query(min_length=1, max_length=256),
    limit: int = Query(default=10, ge=1, le=50),
):
    rows = query_all(f"""
        SELECT
            r.item_id,
            COALESCE(MAX(i.item_name), 'Товар #' || r.item_id::text) AS name,
            MAX(i.category) AS category,
            COUNT(*)::bigint AS shows
        FROM rec_logs r
        LEFT JOIN items i ON i.item_id = r.item_id
        WHERE COALESCE(NULLIF(BTRIM(r.model_version), ''), 'Без версии') = %s
          AND r.item_id IS NOT NULL
        GROUP BY r.item_id
        ORDER BY shows DESC, r.item_id
        LIMIT %s
    """, (version, limit))
    return {"version": version, "items": rows}
