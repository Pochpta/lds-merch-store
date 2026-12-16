from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from sqlalchemy.orm import Session

from database import engines, SessionLocals, Base, shard_for_sku, warehouse_for_sku
import models
from worker import start_workers

for e in engines:
    Base.metadata.create_all(bind=e)

app = FastAPI(title="LDS Merch Inventory Service")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.on_event("startup")
def on_startup():
    start_workers()


@app.get("/health")
def health():
    return {"status": "ok", "service": "inventory", "shards": 2}


@app.get("/inventory/{sku}")
def get_inventory(sku: str):
    shard = shard_for_sku(sku)
    wh = warehouse_for_sku(sku)
    db: Session = SessionLocals[shard]()
    try:
        inv = db.query(models.Inventory).filter_by(warehouse_id=wh, sku=sku).first()
        if not inv:
            raise HTTPException(status_code=404, detail=f"SKU {sku} not found in shard {shard}")
        return {
            "sku": sku,
            "warehouse_id": wh,
            "shard": shard,
            "available": inv.available,
            "reserved": inv.reserved,
            "total": inv.total,
            "version": inv.version,
        }
    finally:
        db.close()


@app.get("/reservations/{order_id}")
def get_reservations(order_id: str):
    result = []
    for shard in (0, 1):
        db: Session = SessionLocals[shard]()
        try:
            rows = db.query(models.Reservation).filter_by(order_id=order_id).all()
            for r in rows:
                result.append({
                    "id": r.id,
                    "order_id": r.order_id,
                    "sku": r.sku,
                    "warehouse_id": r.warehouse_id,
                    "quantity": r.quantity,
                    "status": r.status,
                })
        finally:
            db.close()
    return result