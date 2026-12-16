import os
import json
import time
import uuid
import threading
from datetime import datetime
from confluent_kafka import Producer, Consumer, KafkaError

from database import SessionLocal
import models

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
TOPIC_PAYMENT_REQ = "payment.requested"
TOPIC_REFUND_REQ = "payment.refund.requested"
TOPIC_PAYMENT_SUCCEEDED = "payment.succeeded"
TOPIC_PAYMENT_FAILED = "payment.failed"
TOPIC_PAYMENT_REFUNDED = "payment.refunded"

producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP, "acks": "all"})
stop_event = threading.Event()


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


def handle_payment_requested(event_id, data):
    order_id = str(data["order_id"])
    amount = int(data.get("amount_cents") or data.get("total_cents") or 0)
    currency = data.get("currency", "USD")
    idem_key = data.get("idempotency_key") or f"pay:{order_id}"

    db = SessionLocal()
    try:
        if db.get(models.ProcessedEvent, event_id):
            return

        existing = db.query(models.Payment).filter_by(order_id=order_id).first()
        if existing:
            if existing.status == "captured":
                db.add(models.ProcessedEvent(event_id=event_id, topic=TOPIC_PAYMENT_REQ))
                db.commit()
                return
            if existing.status == "failed":
                add_outbox(
                    db, "payment", order_id, TOPIC_PAYMENT_FAILED,
                    {
                        "event_id": str(uuid.uuid4()),
                        "order_id": order_id,
                        "reason": existing.failure_reason or "payment_failed",
                    },
                )
                db.add(models.ProcessedEvent(event_id=event_id, topic=TOPIC_PAYMENT_REQ))
                db.commit()
                return

        fail_flag = db.get(models.AdminFlag, "fail_next_payment")
        should_fail = fail_flag is not None and fail_flag.value.lower() == "true"

        payment_id = str(uuid.uuid4())
        if should_fail:
            fail_flag.value = "false"
            db.add(models.Payment(
                id=payment_id,
                order_id=order_id,
                amount_cents=amount,
                currency=currency,
                status="failed",
                idempotency_key=idem_key,
                failure_reason="insufficient_funds_simulated",
            ))
            db.add(models.ProcessedEvent(event_id=event_id, topic=TOPIC_PAYMENT_REQ))
            add_outbox(
                db, "payment", order_id, TOPIC_PAYMENT_FAILED,
                {
                    "event_id": str(uuid.uuid4()),
                    "order_id": order_id,
                    "payment_id": payment_id,
                    "reason": "insufficient_funds_simulated",
                },
            )
            db.commit()
            print(f"[payment] FAILED order={order_id}")
            return

        txn_id = f"sim_{uuid.uuid4().hex[:16]}"
        db.add(models.Payment(
            id=payment_id,
            order_id=order_id,
            amount_cents=amount,
            currency=currency,
            status="captured",
            idempotency_key=idem_key,
            provider_txn_id=txn_id,
        ))
        db.flush()
        db.add(models.Ledger(
            account="customer:card",
            debit_cents=amount,
            credit_cents=0,
            payment_id=payment_id,
        ))
        db.add(models.Ledger(
            account="merchant:revenue",
            debit_cents=0,
            credit_cents=amount,
            payment_id=payment_id,
        ))
        db.add(models.ProcessedEvent(event_id=event_id, topic=TOPIC_PAYMENT_REQ))
        add_outbox(
            db, "payment", order_id, TOPIC_PAYMENT_SUCCEEDED,
            {
                "event_id": str(uuid.uuid4()),
                "order_id": order_id,
                "payment_id": payment_id,
                "amount_cents": amount,
                "currency": currency,
                "provider_txn_id": txn_id,
            },
        )
        db.commit()
        print(f"[payment] CAPTURED order={order_id} amount={amount}")
    except Exception as e:
        db.rollback()
        print("[payment] handle error:", e)
    finally:
        db.close()


def handle_refund_requested(event_id, data):
    order_id = str(data["order_id"])
    db = SessionLocal()
    try:
        if db.get(models.ProcessedEvent, event_id):
            return
        payment = db.query(models.Payment).filter_by(order_id=order_id).first()
        if not payment or payment.status != "captured":
            db.add(models.ProcessedEvent(event_id=event_id, topic=TOPIC_REFUND_REQ))
            db.commit()
            return

        amount = payment.amount_cents
        payment.status = "refunded"
        db.add(models.Ledger(
            account="merchant:revenue",
            debit_cents=amount,
            credit_cents=0,
            payment_id=payment.id,
        ))
        db.add(models.Ledger(
            account="customer:card",
            debit_cents=0,
            credit_cents=amount,
            payment_id=payment.id,
        ))
        db.add(models.ProcessedEvent(event_id=event_id, topic=TOPIC_REFUND_REQ))
        add_outbox(
            db, "payment", order_id, TOPIC_PAYMENT_REFUNDED,
            {
                "event_id": str(uuid.uuid4()),
                "order_id": order_id,
                "payment_id": payment.id,
                "amount_cents": amount,
            },
        )
        db.commit()
        print(f"[payment] REFUNDED order={order_id}")
    except Exception as e:
        db.rollback()
        print("[payment] refund error:", e)
    finally:
        db.close()


def handle_message(msg):
    try:
        envelope = json.loads(msg.value().decode("utf-8"))
    except Exception as e:
        print("[payment] bad json:", e)
        return
    event_id = envelope.get("event_id", str(uuid.uuid4()))
    event_type = envelope.get("event_type", "")
    data = envelope.get("data", {})

    print(f"[payment] received {event_type} event_id={event_id}")
    if msg.topic() == TOPIC_PAYMENT_REQ or event_type == TOPIC_PAYMENT_REQ:
        handle_payment_requested(event_id, data)
    elif msg.topic() == TOPIC_REFUND_REQ or event_type == TOPIC_REFUND_REQ:
        handle_refund_requested(event_id, data)


def consumer_loop():
    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": "payment-service-group",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe([TOPIC_PAYMENT_REQ, TOPIC_REFUND_REQ])

    while not stop_event.is_set():
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                continue
            print("[payment] consumer error:", msg.error())
            continue
        try:
            handle_message(msg)
            consumer.commit(msg)
        except Exception as e:
            print("[payment] handle error:", e)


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
                    "occurred_at": datetime.utcnow().isoformat(),
                    "data": json.loads(row.payload),
                }
                produce_event(row.event_type, row.aggregate_id, envelope)
                row.published_at = datetime.utcnow()
            if rows:
                db.commit()
            db.close()
        except Exception as e:
            print("[payment] outbox error:", e)
        time.sleep(1.0)


def start_workers():
    threading.Thread(target=consumer_loop, daemon=True).start()
    threading.Thread(target=outbox_publisher_loop, daemon=True).start()