import os
import json
import time
import uuid
import threading
from datetime import datetime
from confluent_kafka import Producer, Consumer, KafkaError

from database import SessionLocals, shard_for_sku, warehouse_for_sku
import models

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
TOPIC_ORDER_CREATED = "order.created"
TOPIC_COMMIT_REQ = "inventory.commit.requested"
TOPIC_RELEASE_REQ = "inventory.release.requested"
TOPIC_RESERVED = "inventory.reserved"
TOPIC_FAILED = "inventory.failed"
TOPIC_COMMITTED = "inventory.committed"
TOPIC_LOW_STOCK = "inventory.low_stock"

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


def reserve_item(order_id, product_id, sku, quantity, incoming_event_id):
    shard = shard_for_sku(sku)
    wh = warehouse_for_sku(sku)
    db = SessionLocals[shard]()
    try:
        existing = (
            db.query(models.Reservation)
            .filter_by(order_id=order_id, sku=sku)
            .first()
        )
        if existing:
            db.close()
            return True, None, shard, None, False

        inv = (
            db.query(models.Inventory)
            .filter_by(warehouse_id=wh, sku=sku)
            .with_for_update()
            .first()
        )
        if not inv:
            db.rollback()
            db.close()
            return False, f"inventory_not_found:{sku}", shard, None, False

        if inv.available < quantity:
            db.rollback()
            db.close()
            return False, f"out_of_stock:{sku}", shard, None, False

        inv.available -= quantity
        inv.reserved += quantity
        inv.version += 1
        if not inv.product_id and product_id:
            inv.product_id = str(product_id)

        db.add(models.Reservation(
            id=str(uuid.uuid4()),
            order_id=str(order_id),
            product_id=str(product_id) if product_id else None,
            sku=sku,
            warehouse_id=wh,
            quantity=quantity,
            status="reserved",
        ))

        if not db.get(models.ProcessedEvent, incoming_event_id):
            db.add(models.ProcessedEvent(
                event_id=incoming_event_id,
                topic=TOPIC_ORDER_CREATED,
            ))

        low_stock = inv.available <= 10
        if low_stock:
            add_outbox(
                db, "inventory", sku, TOPIC_LOW_STOCK,
                {
                    "event_id": str(uuid.uuid4()),
                    "sku": sku,
                    "warehouse_id": wh,
                    "available": inv.available,
                },
            )

        db.commit()
        return True, None, shard, db, low_stock
    except Exception as e:
        db.rollback()
        db.close()
        return False, f"error:{e}", shard, None, False


def release_reservation(order_id, sku, quantity=None):
    shard = shard_for_sku(sku)
    wh = warehouse_for_sku(sku)
    db = SessionLocals[shard]()
    try:
        res = (
            db.query(models.Reservation)
            .filter_by(order_id=order_id, sku=sku)
            .with_for_update()
            .first()
        )
        if not res or res.status != "reserved":
            db.rollback()
            return

        qty = quantity or res.quantity
        inv = (
            db.query(models.Inventory)
            .filter_by(warehouse_id=wh, sku=sku)
            .with_for_update()
            .first()
        )
        if inv:
            inv.reserved = max(0, inv.reserved - qty)
            inv.available += qty
            inv.version += 1
        res.status = "released"
        db.commit()
    except Exception as e:
        db.rollback()
        print("[inventory] release error:", e)
    finally:
        db.close()


def commit_reservation(order_id, sku, quantity=None):
    shard = shard_for_sku(sku)
    wh = warehouse_for_sku(sku)
    db = SessionLocals[shard]()
    committed = False
    try:
        res = (
            db.query(models.Reservation)
            .filter_by(order_id=order_id, sku=sku)
            .with_for_update()
            .first()
        )
        if not res or res.status != "reserved":
            db.rollback()
            return False

        qty = quantity or res.quantity
        inv = (
            db.query(models.Inventory)
            .filter_by(warehouse_id=wh, sku=sku)
            .with_for_update()
            .first()
        )
        if inv:
            inv.reserved = max(0, inv.reserved - qty)
            inv.version += 1
        res.status = "committed"
        db.commit()
        committed = True
    except Exception as e:
        db.rollback()
        print("[inventory] commit error:", e)
    finally:
        db.close()
    return committed


def handle_order_created(event_id, data):
    order_id = data["order_id"]
    items = data.get("items", [])
    reserved_skus = []

    for item in items:
        sku = item["sku"]
        product_id = item.get("product_id")
        qty = int(item.get("quantity", 1))

        ok, reason, shard, db, low_stock = reserve_item(
            order_id, product_id, sku, qty, event_id
        )
        if not ok:
            for r_sku in reserved_skus:
                release_reservation(order_id, r_sku)
            fail_shard = shard_for_sku(sku)
            fdb = SessionLocals[fail_shard]()
            add_outbox(
                fdb, "inventory", order_id, TOPIC_FAILED,
                {
                    "event_id": str(uuid.uuid4()),
                    "order_id": order_id,
                    "reason": reason,
                    "sku": sku,
                    "items": items,
                },
            )
            fdb.commit()
            fdb.close()
            print(f"[inventory] FAILED order={order_id} reason={reason}")
            return
        reserved_skus.append(sku)
        if db:
            db.close()

    first_sku = items[0]["sku"] if items else ""
    out_shard = shard_for_sku(first_sku) if first_sku else 0
    odb = SessionLocals[out_shard]()
    add_outbox(
        odb, "inventory", order_id, TOPIC_RESERVED,
        {
            "event_id": str(uuid.uuid4()),
            "order_id": order_id,
            "items": items,
        },
    )
    odb.commit()
    odb.close()
    print(f"[inventory] RESERVED order={order_id} items={reserved_skus}")


def handle_commit_requested(event_id, data):
    order_id = data["order_id"]
    items = data.get("items", [])
    committed_skus = []
    for item in items:
        if commit_reservation(order_id, item["sku"], item.get("quantity")):
            committed_skus.append(item["sku"])

    first_sku = items[0]["sku"] if items else ""
    out_shard = shard_for_sku(first_sku) if first_sku else 0
    odb = SessionLocals[out_shard]()
    add_outbox(
        odb, "inventory", order_id, TOPIC_COMMITTED,
        {
            "event_id": str(uuid.uuid4()),
            "order_id": order_id,
            "items": items,
        },
    )
    odb.commit()
    odb.close()
    print(f"[inventory] COMMITTED order={order_id} skus={committed_skus}")


def handle_release_requested(event_id, data):
    order_id = data["order_id"]
    for item in data.get("items", []):
        release_reservation(order_id, item["sku"], item.get("quantity"))
    print(f"[inventory] RELEASED order={order_id}")


def handle_message(msg):
    try:
        envelope = json.loads(msg.value().decode("utf-8"))
    except Exception as e:
        print("[inventory] bad json:", e)
        return
    event_id = envelope.get("event_id", str(uuid.uuid4()))
    event_type = envelope.get("event_type", "")
    data = envelope.get("data", {})

    print(f"[inventory] received {event_type} event_id={event_id}")
    if msg.topic() == TOPIC_ORDER_CREATED or event_type == TOPIC_ORDER_CREATED:
        handle_order_created(event_id, data)
    elif msg.topic() == TOPIC_COMMIT_REQ or event_type == TOPIC_COMMIT_REQ:
        handle_commit_requested(event_id, data)
    elif msg.topic() == TOPIC_RELEASE_REQ or event_type == TOPIC_RELEASE_REQ:
        handle_release_requested(event_id, data)


def consumer_loop():
    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": "inventory-service-group",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe([TOPIC_ORDER_CREATED, TOPIC_COMMIT_REQ, TOPIC_RELEASE_REQ])

    while not stop_event.is_set():
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                continue
            print("[inventory] consumer error:", msg.error())
            continue
        try:
            handle_message(msg)
            consumer.commit(msg)
        except Exception as e:
            print("[inventory] handle error:", e)


def outbox_publisher_loop():
    while not stop_event.is_set():
        try:
            for SessionLocal in SessionLocals:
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
            print("[inventory] outbox error:", e)
        time.sleep(1.0)


def start_workers():
    threading.Thread(target=consumer_loop, daemon=True).start()
    threading.Thread(target=outbox_publisher_loop, daemon=True).start()