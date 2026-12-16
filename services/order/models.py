from sqlalchemy import Column, String, Integer, BigInteger, DateTime, Text
from datetime import datetime
from database import Base


class OrderItem(Base):
    __tablename__ = "order_items"

    id = Column(BigInteger, primary_key=True, autoincrement=True)
    order_id = Column(String(64), nullable=False, index=True)
    product_id = Column(String(64), nullable=True)
    sku = Column(String(64), nullable=False)
    quantity = Column(Integer, nullable=False)
    unit_price_cents = Column(Integer, nullable=False)


class IdempotencyKey(Base):
    __tablename__ = "idempotency_keys"

    key = Column(String(128), primary_key=True)
    order_id = Column(String(64), nullable=False)
    response_status = Column(Integer, nullable=False, default=201)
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


class DlqMessage(Base):
    __tablename__ = "dlq_messages"

    id = Column(BigInteger, primary_key=True, autoincrement=True)
    topic = Column(String(128), nullable=False)
    event_id = Column(String(64), nullable=True)
    payload = Column(Text, nullable=False)
    error = Column(Text, nullable=True)
    retries = Column(Integer, nullable=False, default=0)
    created_at = Column(DateTime, default=datetime.utcnow)
    replayed_at = Column(DateTime, nullable=True)