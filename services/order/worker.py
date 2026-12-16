import os
import json
import time
import uuid
import threading
from datetime import datetime, timezone
from sqlalchemy import text
from confluent_kafka import Producer, Consumer, KafkaError

from database import SessionLocal
import models

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")

TOPIC_ORDER_CREATED = "order.created"
TOPIC_ORDER_CONFIRMED = "order.confirmed"
TOPIC_ORDER_CANCELLED = "order.cancelled"
TOPIC_INVENTORY_RESERVED = "inventory.reserved"
TOPIC_INVENTORY_FAILED = "inventory.failed"
TOPIC_INVENTORY_COMMITTED = "inventory.committed"
TOPIC_COMMIT_REQ = "inventory.commit.requested"
TOPIC_RELEASE_REQ = "inventory.release.requested"
TOPIC_PAYMENT_REQ = "payment.requested"
TOPIC_PAYMENT_SUCCEEDED = "payment.succeeded"
TOPIC_PAYMENT_FAILED = "payment.failed"
TOPIC_DLQ = "orders.dlq"

producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP, "acks": "all"})
stop_event = threading.Event()

CONSUMED_TOPICS = [
    TOPIC_INVENTORY_RESERVED,
    TOPIC_INVENTORY_FAILED,
    TOPIC_INVENTORY_COMMITTED,
    TOPIC_PAYMENT_SUCCEEDED,
    TOPIC_PAYMENT_FAILED,
]


def produce_event(topic, key, envelope):
    producer.produce(
        topic,
        key=str(key).encode("utf-8"),
        value=json.dumps(envelope).encode("utf-8"),
    )
    producer.flush(5)


def add_outbox(db, aggregate_type, aggregate_id, event_type, payload_obj):
    event_id = str(uuid.uuid4())
    db.add(models.Outbox(
        aggregate_type=aggregate_type,
        aggregate_id=str(aggregate_id),
        event_type=event_type,
        event_id=event_id,
        payload=json.dumps(payload_obj),
    ))
    return event_id


def get_order_row(db, order_id):
    row = db.execute(
        text("""
            SELECT id, user_id, status, total_cents, currency, idempotency_key, created_at
            FROM orders WHERE id = :id ORDER BY created_at DESC LIMIT 1
        """),
        {"id": order_id},
    ).mappings().first()
    return dict(row) if row else None


def update_order_status(db, order_id, new_status):
    db.execute(
        text("""
            UPDATE orders SET status = :status, updated_at = now()
            WHERE id = :id
        """),
        {"status": new_status, "id": order_id},
    )


def handle_inventory_reserved(event_id, data):
    order_id = str(data["order_id"])
    db = SessionLocal()
    try:
        if db.get(models.ProcessedEvent, event_id):
            return
        order = get_order_row(db, order_id)
        if not order:
            print(f"[order] unknown order={order_id}")
            return
        if order["status"] != "pending":
            db.add(models.ProcessedEvent(event_id=event_id, topic=TOPIC_INVENTORY_RESERVED))
            db.commit()
            return

        update_order_status(db, order_id, "reserved")
        add_outbox(
            db, "order", order_id, TOPIC_PAYMENT_REQ,
            {
                "event_id": str(uuid.uuid4()),
                "order_id": order_id,
                "amount_cents": order["total_cents"],
                "currency": order["currency"],
                "idempotency_key": f"pay:{order_id}",
            },
        )
        db.add(models.ProcessedEvent(event_id=event_id, topic=TOPIC_INVENTORY_RESERVED))
        db.commit()
        print(f"[order] RESERVED -> payment.requested order={order_id}")
    except Exception as e:
        db.rollback()
        print("[order] handle_inventory_reserved error:", e)
        raise
    finally:
        db.close()


def handle_inventory_failed(event_id, data):
    order_id = str(data["order_id"])
    db = SessionLocal()
    try:
        if db.get(models.ProcessedEvent, event_id):
            return
        order = get_order_row(db, order_id)
        if not order:
            return
        if order["status"] in ("cancelled", "confirmed"):
            db.add(models.ProcessedEvent(event_id=event_id, topic=TOPIC_INVENTORY_FAILED))
            db.commit()
            return

        update_order_status(db, order_id, "cancelled")
        add_outbox(
            db, "order", order_id, TOPIC_ORDER_CANCELLED,
            {
                "event_id": str(uuid.uuid4()),
                "order_id": order_id,
                "reason": data.get("reason", "inventory_failed"),
            },
        )
        db.add(models.ProcessedEvent(event_id=event_id, topic=TOPIC_INVENTORY_FAILED))
        db.commit()
        print(f"[order] CANCELLED (inventory failed) order={order_id}")
    except Exception as e:
        db.rollback()
        print("[order] handle_inventory_failed error:", e)
        raise
    finally:
        db.close()


def handle_payment_succeeded(event_id, data):
    order_id = str(data["order_id"])
    db = SessionLocal()
    try:
        if db.get(models.ProcessedEvent, event_id):
            return
        order = get_order_row(db, order_id)
        if not order:
            return
        if order["status"] == "confirmed":
            db.add(models.ProcessedEvent(event_id=event_id, topic=TOPIC_PAYMENT_SUCCEEDED))
            db.commit()
            return

        items = db.query(models.OrderItem).filter_by(order_id=order_id).all()
        items_payload = [
            {"product_id": it.product_id, "sku": it.sku, "quantity": it.quantity}
            for it in items
        ]
        update_order_status(db, order_id, "paid")
        add_outbox(
            db, "order", order_id, TOPIC_COMMIT_REQ,
            {
                "event_id": str(uuid.uuid4()),
                "order_id": order_id,
                "items": items_payload,
            },
        )
        db.add(models.ProcessedEvent(event_id=event_id, topic=TOPIC_PAYMENT_SUCCEEDED))
        db.commit()
        print(f"[order] PAID -> inventory.commit.requested order={order_id}")
    except Exception as e:
        db.rollback()
        print("[order] handle_payment_succeeded error:", e)
        raise
    finally:
        db.close()


def handle_payment_failed(event_id, data):
    order_id = str(data["order_id"])
    db = SessionLocal()
    try:
        if db.get(models.ProcessedEvent, event_id):
            return
        order = get_order_row(db, order_id)
        if not order:
            return
        if order["status"] in ("cancelled", "confirmed"):
            db.add(models.ProcessedEvent(event_id=event_id, topic=TOPIC_PAYMENT_FAILED))
            db.commit()
            return

        items = db.query(models.OrderItem).filter_by(order_id=order_id).all()
        items_payload = [
            {"product_id": it.product_id, "sku": it.sku, "quantity": it.quantity}
            for it in items
        ]
        update_order_status(db, order_id, "cancelled")
        add_outbox(
            db, "order", order_id, TOPIC_RELEASE_REQ,
            {
                "event_id": str(uuid.uuid4()),
                "order_id": order_id,
                "items": items_payload,
            },
        )
        add_outbox(
            db, "order", order_id, TOPIC_ORDER_CANCELLED,
            {
                "event_id": str(uuid.uuid4()),
                "order_id": order_id,
                "reason": data.get("reason", "payment_failed"),
            },
        )
        db.add(models.ProcessedEvent(event_id=event_id, topic=TOPIC_PAYMENT_FAILED))
        db.commit()
        print(f"[order] CANCELLED (payment failed) + release requested order={order_id}")
    except Exception as e:
        db.rollback()
        print("[order] handle_payment_failed error:", e)
        raise
    finally:
        db.close()


def handle_inventory_committed(event_id, data):
    order_id = str(data["order_id"])
    db = SessionLocal()
    try:
        if db.get(models.ProcessedEvent, event_id):
            return
        order = get_order_row(db, order_id)
        if not order:
            return
        update_order_status(db, order_id, "confirmed")
        add_outbox(
            db, "order", order_id, TOPIC_ORDER_CONFIRMED,
            {
                "event_id": str(uuid.uuid4()),
                "order_id": order_id,
                "total_cents": order["total_cents"],
                "currency": order["currency"],
            },
        )
        db.add(models.ProcessedEvent(event_id=event_id, topic=TOPIC_INVENTORY_COMMITTED))
        db.commit()
        print(f"[order] CONFIRMED order={order_id}")
    except Exception as e:
        db.rollback()
        print("[order] handle_inventory_committed error:", e)
        raise
    finally:
        db.close()


def dispatch_envelope(envelope, topic):
    event_id = envelope.get("event_id") or str(uuid.uuid4())
    event_type = envelope.get("event_type") or topic
    data = envelope.get("data", {})
    print(f"[order] received {event_type} event_id={event_id}")

    if topic == TOPIC_INVENTORY_RESERVED or event_type == TOPIC_INVENTORY_RESERVED:
        handle_inventory_reserved(event_id, data)
    elif topic == TOPIC_INVENTORY_FAILED or event_type == TOPIC_INVENTORY_FAILED:
        handle_inventory_failed(event_id, data)
    elif topic == TOPIC_PAYMENT_SUCCEEDED or event_type == TOPIC_PAYMENT_SUCCEEDED:
        handle_payment_succeeded(event_id, data)
    elif topic == TOPIC_PAYMENT_FAILED or event_type == TOPIC_PAYMENT_FAILED:
        handle_payment_failed(event_id, data)
    elif topic == TOPIC_INVENTORY_COMMITTED or event_type == TOPIC_INVENTORY_COMMITTED:
        handle_inventory_committed(event_id, data)
    else:
        print(f"[order] unhandled topic/event: {topic}/{event_type}")


def save_to_dlq(topic, raw_value, error):
    db = SessionLocal()
    try:
        db.add(models.DlqMessage(
            topic=topic,
            event_id=None,
            payload=raw_value,
            error=str(error),
            retries=3,
        ))
        db.commit()
    except Exception as e:
        db.rollback()
        print("[order] dlq save error:", e)
    finally:
        db.close()
    try:
        producer.produce(TOPIC_DLQ, key=b"dlq", value=raw_value.encode("utf-8"))
        producer.flush(5)
    except Exception as e:
        print("[order] dlq produce error:", e)


def consumer_loop():
    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": "order-service-group",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe(CONSUMED_TOPICS)

    while not stop_event.is_set():
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                continue
            print("[order] consumer error:", msg.error())
            continue

        topic = msg.topic()
        raw_value = msg.value().decode("utf-8", errors="replace")

        try:
            envelope = json.loads(raw_value)
            dispatch_envelope(envelope, topic)
            consumer.commit(msg)
        except Exception as e:
            print(f"[order] processing failed, sending to DLQ. error={e}")
            save_to_dlq(topic, raw_value, e)
            consumer.commit(msg)


def outbox_publisher_loop():
    while not stop_event.is_set():
        try:
            db = SessionLocal()
            rows = (
                db.query(models.Outbox)
                .filter(models.Outbox.published_at.is_(None))
                .order_by(models.Outbox.id)
                .limit(100)
                .all()
            )
            for row in rows:
                envelope = {
                    "event_id": row.event_id,
                    "event_type": row.event_type,
                    "occurred_at": datetime.now(timezone.utc).isoformat(),
                    "data": json.loads(row.payload),
                }
                produce_event(row.event_type, row.aggregate_id, envelope)
                row.published_at = datetime.utcnow()
            if rows:
                db.commit()
            db.close()
        except Exception as e:
            print("[order] outbox error:", e)
        time.sleep(1.0)


def start_workers():
    threading.Thread(target=consumer_loop, daemon=True).start()
    threading.Thread(target=outbox_publisher_loop, daemon=True).start()