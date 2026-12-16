import os
import zlib
from sqlalchemy import create_engine
from sqlalchemy.orm import declarative_base, sessionmaker

SHARD_0_URL = os.getenv(
    "SHARD_0_URL",
    "postgresql://lds_user:lds_password@inventory-shard-0:5432/inventory_shard_0",
)
SHARD_1_URL = os.getenv(
    "SHARD_1_URL",
    "postgresql://lds_user:lds_password@inventory-shard-1:5432/inventory_shard_1",
)

engines = [create_engine(SHARD_0_URL), create_engine(SHARD_1_URL)]
SessionLocals = [
    sessionmaker(autocommit=False, autoflush=False, bind=e) for e in engines
]
Base = declarative_base()


def shard_for_sku(sku: str) -> int:
    # Детерминированное шардирование по SKU: CRC32 % 2
    return zlib.crc32(sku.encode("utf-8")) % 2


def warehouse_for_sku(sku: str) -> str:
    return f"wh-shard-{shard_for_sku(sku)}-main"