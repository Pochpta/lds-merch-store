from sqlalchemy import Column, String, Integer, BigInteger, DateTime, UniqueConstraint
from datetime import datetime
from database import Base


class Inventory(Base):
    __tablename__ = "inventory"

    warehouse_id = Column(String(64), primary_key=True)
    sku = Column(String(64), primary_key=True)
    product_id = Column(String(64), nullable=True)
    available = Column(Integer, nullable=False, default=0)
    reserved = Column(Integer, nullable=False, default=0)
    total = Column(Integer, nullable=False, default=0)
    version = Column(Integer, nullable=False, default=0)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)


class Reservation(Base):
    __tablename__ = "reservations"

    id = Column(String(64), primary_key=True)
    order_id = Column(String(64), nullable=False, index=True)
    product_id = Column(String(64), nullable=True)
    sku = Column(String(64), nullable=False)
    warehouse_id = Column(String(64), nullable=False)
    quantity = Column(Integer, nullable=False)
    status = Column(String(16), nullable=False, default="reserved")
    created_at = Column(DateTime, default=datetime.utcnow)

    __table_args__ = (
        UniqueConstraint("order_id", "sku", name="uq_reservation_order_sku"),
    )


class Outbox(Base):
    __tablename__ = "outbox"

    id = Column(BigInteger, primary_key=True, autoincrement=True)
    aggregate_type = Column(String(64), nullable=False)
    aggregate_id = Column(String(64), nullable=False)
    event_type = Column(String(64), nullable=False)
    event_id = Column(String(64), unique=True, nullable=False)
    payload = Column(String, nullable=False)
    created_at = Column(DateTime, default=datetime.utcnow)
    published_at = Column(DateTime, nullable=True)


class ProcessedEvent(Base):
    __tablename__ = "processed_events"

    event_id = Column(String(64), primary_key=True)
    topic = Column(String(128), nullable=False)
    processed_at = Column(DateTime, default=datetime.utcnow)