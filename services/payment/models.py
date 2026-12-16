from sqlalchemy import Column, String, Integer, BigInteger, DateTime, Text, ForeignKey
from datetime import datetime
from database import Base


class Payment(Base):
    __tablename__ = "payments"

    id = Column(String(64), primary_key=True)
    order_id = Column(String(64), unique=True, nullable=False, index=True)
    amount_cents = Column(Integer, nullable=False)
    currency = Column(String(3), nullable=False, default="USD")
    status = Column(String(16), nullable=False, default="pending")
    idempotency_key = Column(String(128), unique=True, nullable=False)
    provider_txn_id = Column(String(128), nullable=True)
    failure_reason = Column(String(255), nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)


class Ledger(Base):
    __tablename__ = "ledger"

    id = Column(BigInteger, primary_key=True, autoincrement=True)
    account = Column(String(64), nullable=False)
    debit_cents = Column(Integer, nullable=False, default=0)
    credit_cents = Column(Integer, nullable=False, default=0)
    payment_id = Column(String(64), ForeignKey("payments.id"), nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow)


class Outbox(Base):
    __tablename__ = "outbox"

    id = Column(BigInteger, primary_key=True, autoincrement=True)
    aggregate_type = Column(String(64), nullable=False)
    aggregate_id = Column(String(64), nullable=False)
    event_type = Column(String(64), nullable=False)
    event_id = Column(String(64), unique=True, nullable=False)
    payload = Column(Text, nullable=False)
    created_at = Column(DateTime, default=datetime.utcnow)
    published_at = Column(DateTime, nullable=True)


class ProcessedEvent(Base):
    __tablename__ = "processed_events"

    event_id = Column(String(64), primary_key=True)
    topic = Column(String(128), nullable=False)
    processed_at = Column(DateTime, default=datetime.utcnow)


class AdminFlag(Base):
    __tablename__ = "admin_flags"

    name = Column(String(64), primary_key=True)
    value = Column(String(255), nullable=False)