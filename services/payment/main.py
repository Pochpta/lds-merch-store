from fastapi import FastAPI, Depends, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from sqlalchemy.orm import Session

from database import engine, Base, get_db
import models
from worker import start_workers

Base.metadata.create_all(bind=engine)

app = FastAPI(title="LDS Merch Payment Service")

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
    return {"status": "ok", "service": "payment"}


@app.post("/_admin/fail-next-payment")
def fail_next_payment(db: Session = Depends(get_db)):
    flag = db.get(models.AdminFlag, "fail_next_payment")
    if flag:
        flag.value = "true"
    else:
        db.add(models.AdminFlag(name="fail_next_payment", value="true"))
    db.commit()
    return {"ok": True, "message": "Next payment will be simulated as failed"}


@app.get("/payments/{order_id}")
def get_payment(order_id: str, db: Session = Depends(get_db)):
    p = db.query(models.Payment).filter_by(order_id=order_id).first()
    if not p:
        raise HTTPException(status_code=404, detail="Payment not found")
    return {
        "id": p.id,
        "order_id": p.order_id,
        "amount_cents": p.amount_cents,
        "currency": p.currency,
        "status": p.status,
        "idempotency_key": p.idempotency_key,
        "provider_txn_id": p.provider_txn_id,
        "failure_reason": p.failure_reason,
    }


@app.get("/ledger/{order_id}")
def get_ledger(order_id: str, db: Session = Depends(get_db)):
    p = db.query(models.Payment).filter_by(order_id=order_id).first()
    if not p:
        raise HTTPException(status_code=404, detail="Payment not found")
    rows = db.query(models.Ledger).filter_by(payment_id=p.id).order_by(models.Ledger.id).all()
    return [
        {
            "id": r.id,
            "account": r.account,
            "debit_cents": r.debit_cents,
            "credit_cents": r.credit_cents,
        }
        for r in rows
    ]