from database import engines, SessionLocals, Base, shard_for_sku, warehouse_for_sku
import models

for e in engines:
    Base.metadata.create_all(bind=e)

SKUS = {
    "XAV-ACR-01": 100,
    "CAL-JWL-01": 50,
    "VAL-JWL-01": 30,
    "ZAY-PLS-01": 500,
    "RAF-BDG-01": 1000,
    "SYL-PRF-01": 300,
    "XAV-PRF-01": 300,
    "ZAY-PRF-01": 300,
}

for sku, total in SKUS.items():
    shard = shard_for_sku(sku)
    wh = warehouse_for_sku(sku)
    db = SessionLocals[shard]()
    inv = db.query(models.Inventory).filter_by(warehouse_id=wh, sku=sku).first()
    if inv:
        inv.total = total
        inv.available = total
        inv.reserved = 0
        inv.version += 1
    else:
        db.add(models.Inventory(
            warehouse_id=wh,
            sku=sku,
            available=total,
            reserved=0,
            total=total,
            version=0,
        ))
    db.commit()
    db.close()
    print(f"Seeded {sku} -> shard {shard} ({wh}), total={total}")

print("Inventory seed complete.")