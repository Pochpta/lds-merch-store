import uuid
from datetime import datetime, timezone
from fastapi import FastAPI, Depends, HTTPException, Header, Request
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from sqlalchemy import text
from sqlalchemy.orm import Session

from database import engine, Base, get_db, ensure_partitioned_orders_table, SessionLocal
import models
from worker import start_workers, add_outbox, dispatch_envelope, TOPIC_ORDER_CREATED

ensure_partitioned_orders_table()
Base.metadata.create_all(bind=engine)

app = FastAPI(title="LDS Merch Order Service (Saga Orchestrator)")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.on_event("startup")
def on_startup():
    start_workers()


class OrderCreateRequest(BaseModel):
    product_id: str | None = None
    sku: str
    quantity: int = 1
    unit_price_cents: int = 1500
    currency: str = "USD"
    idempotency_key: str | None = None


@app.get("/health")
def health():
    return {"status": "ok", "service": "order"}


@app.post("/orders", status_code=201)
def create_order(
    payload: OrderCreateRequest,
    idempotency_key_header: str | None = Header(default=None, alias="Idempotency-Key"),
    db: Session = Depends(get_db),
):
    idem_key = idempotency_key_header or payload.idempotency_key or str(uuid.uuid4())

    existing = db.get(models.IdempotencyKey, idem_key)
    if existing:
        order = get_order_dict(db, existing.order_id)
        return {"idempotent_replay": True, "order": order}

    order_id = str(uuid.uuid4())
    quantity = max(1, int(payload.quantity))
    total_cents = int(payload.unit_price_cents) * quantity

    db.execute(
        text("""
            INSERT INTO orders (id, user_id, status, total_cents, currency, idempotency_key)
            VALUES (:id, 'guest', 'pending', :total, :currency, :idem)
        """),
        {
            "id": order_id,
            "total": total_cents,
            "currency": payload.currency,
            "idem": idem_key,
        },
    )
    db.add(models.OrderItem(
        order_id=order_id,
        product_id=payload.product_id,
        sku=payload.sku,
        quantity=quantity,
        unit_price_cents=payload.unit_price_cents,
    ))
    db.add(models.IdempotencyKey(key=idem_key, order_id=order_id, response_status=201))
    add_outbox(
        db, "order", order_id, TOPIC_ORDER_CREATED,
        {
            "event_id": str(uuid.uuid4()),
            "order_id": order_id,
            "items": [
                {
                    "product_id": payload.product_id,
                    "sku": payload.sku,
                    "quantity": quantity,
                    "unit_price_cents": payload.unit_price_cents,
                }
            ],
            "total_cents": total_cents,
            "currency": payload.currency,
        },
    )
    db.commit()

    order = get_order_dict(db, order_id)
    return {"idempotent_replay": False, "order": order}


def get_order_dict(db: Session, order_id: str):
    row = db.execute(
        text("""
            SELECT id, user_id, status, total_cents, currency, idempotency_key, created_at, updated_at
            FROM orders WHERE id = :id ORDER BY created_at DESC LIMIT 1
        """),
        {"id": order_id},
    ).mappings().first()
    if not row:
        return None
    items = db.query(models.OrderItem).filter_by(order_id=order_id).all()
    return {
        "id": row["id"],
        "user_id": row["user_id"],
        "status": row["status"],
        "total_cents": row["total_cents"],
        "currency": row["currency"],
        "idempotency_key": row["idempotency_key"],
        "created_at": row["created_at"].isoformat() if row["created_at"] else None,
        "updated_at": row["updated_at"].isoformat() if row["updated_at"] else None,
        "items": [
            {
                "product_id": it.product_id,
                "sku": it.sku,
                "quantity": it.quantity,
                "unit_price_cents": it.unit_price_cents,
            }
            for it in items
        ],
    }


@app.get("/orders/{order_id}")
def get_order(order_id: str, db: Session = Depends(get_db)):
    order = get_order_dict(db, order_id)
    if not order:
        raise HTTPException(status_code=404, detail="Order not found")
    return order


@app.get("/orders")
def list_orders(limit: int = 20, db: Session = Depends(get_db)):
    rows = db.execute(
        text("""
            SELECT id FROM orders ORDER BY created_at DESC LIMIT :lim
        """),
        {"lim": limit},
    ).mappings().all()
    return [get_order_dict(db, r["id"]) for r in rows]


@app.get("/_admin/dlq")
def list_dlq(db: Session = Depends(get_db)):
    rows = db.query(models.DlqMessage).order_by(models.DlqMessage.id.desc()).limit(50).all()
    return [
        {
            "id": r.id,
            "topic": r.topic,
            "payload": r.payload,
            "error": r.error,
            "retries": r.retries,
            "replayed_at": r.replayed_at.isoformat() if r.replayed_at else None,
        }
        for r in rows
    ]


@app.post("/_admin/dlq/replay")
def replay_dlq(db: Session = Depends(get_db)):
    rows = (
        db.query(models.DlqMessage)
        .filter(models.DlqMessage.replayed_at.is_(None))
        .order_by(models.DlqMessage.id.asc())
        .all()
    )
    replayed = 0
    for r in rows:
        try:
            import json
            envelope = json.loads(r.payload)
            dispatch_envelope(envelope, r.topic)
            r.replayed_at = datetime.utcnow()
            replayed += 1
        except Exception as e:
            print(f"[dlq replay] failed id={r.id}: {e}")
    db.commit()
    return {"replayed": replayed}