import os
import json
import time
import threading
from fastapi import FastAPI
from confluent_kafka import Consumer, KafkaError
import redis

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")

redis_client = redis.from_url(REDIS_URL, decode_responses=True)
stop_event = threading.Event()

TOPICS = ["order.confirmed", "order.cancelled", "inventory.low_stock"]

app = FastAPI(title="LDS Merch Notification Service")


def consumer_loop():
    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": "notification-service-group",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe(TOPICS)

    while not stop_event.is_set():
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                continue
            print("[notification] consumer error:", msg.error())
            continue
        try:
            envelope = json.loads(msg.value().decode("utf-8"))
            event_type = envelope.get("event_type", msg.topic())
            data = envelope.get("data", {})
            record = {
                "event_id": envelope.get("event_id"),
                "event_type": event_type,
                "data": data,
                "received_at": time.time(),
            }
            redis_client.lpush("notifications:all", json.dumps(record))
            redis_client.ltrim("notifications:all", 0, 199)
            print(f"[notification] stored event={event_type} data={data}")
            consumer.commit(msg)
        except Exception as e:
            print("[notification] handle error:", e)


@app.on_event("startup")
def on_startup():
    threading.Thread(target=consumer_loop, daemon=True).start()


@app.get("/health")
def health():
    return {"status": "ok", "service": "notification"}


@app.get("/notifications")
def get_notifications(limit: int = 20):
    raw = redis_client.lrange("notifications:all", 0, limit - 1)
    return [json.loads(x) for x in raw]