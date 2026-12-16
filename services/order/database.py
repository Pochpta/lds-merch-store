import os
from sqlalchemy import create_engine, text
from sqlalchemy.orm import declarative_base, sessionmaker
from datetime import datetime, timezone

DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://lds_user:lds_password@orders-db:5432/orders_db",
)

engine = create_engine(DATABASE_URL)
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
Base = declarative_base()


def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


def ensure_partitioned_orders_table():
    """Создает партиционированную по RANGE(created_at) таблицу orders и партиции."""
    with engine.begin() as conn:
        conn.execute(text("""
            CREATE TABLE IF NOT EXISTS orders (
                id VARCHAR(64) NOT NULL,
                user_id VARCHAR(64) NOT NULL DEFAULT 'guest',
                status VARCHAR(32) NOT NULL,
                total_cents INTEGER NOT NULL,
                currency VARCHAR(3) NOT NULL DEFAULT 'USD',
                idempotency_key VARCHAR(128) NOT NULL,
                created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                PRIMARY KEY (id, created_at)
            ) PARTITION BY RANGE (created_at);
        """))
        # Default partition — гарантирует вставку при любых датах
        conn.execute(text("""
            CREATE TABLE IF NOT EXISTS orders_default PARTITION OF orders DEFAULT;
        """))
        # Явные помесячные партиции на текущий и следующие 2 месяца
        now = datetime.now(timezone.utc)
        y, m = now.year, now.month
        for _ in range(3):
            start = datetime(y, m, 1, tzinfo=timezone.utc)
            if m == 12:
                end = datetime(y + 1, 1, 1, tzinfo=timezone.utc)
            else:
                end = datetime(y, m + 1, 1, tzinfo=timezone.utc)
            pname = f"orders_{y}_{m:02d}"
            conn.execute(text(f"""
                CREATE TABLE IF NOT EXISTS {pname}
                PARTITION OF orders
                FOR VALUES FROM ('{start.isoformat()}') TO ('{end.isoformat()}');
            """))
            if m == 12:
                y, m = y + 1, 1
            else:
                m += 1