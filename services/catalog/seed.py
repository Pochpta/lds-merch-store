from sqlalchemy import text
from database import SessionLocal, engine, Base
import models

Base.metadata.create_all(bind=engine)
db = SessionLocal()

# Очищаем старые данные
db.query(models.Product).delete()
db.query(models.Character).delete()
db.query(models.Category).delete()
db.commit()

# Персонажи
xavier = models.Character(code="xavier", display_name="Xavier")
zayne = models.Character(code="zayne", display_name="Zayne")
rafayel = models.Character(code="rafayel", display_name="Rafayel")
sylus = models.Character(code="sylus", display_name="Sylus")
caleb = models.Character(code="caleb", display_name="Caleb")
valko = models.Character(code="valko", display_name="Valko")
db.add_all([xavier, zayne, rafayel, sylus, caleb, valko])
db.commit()

# Категории
badge = models.Category(code="badge", display_name="Badges")
acrylic = models.Category(code="acrylic_stand", display_name="Acrylic Stands")
plush = models.Category(code="plush", display_name="Plushies")
jewelry = models.Category(code="jewelry", display_name="Jewelry & Accessories")
perfume = models.Category(code="perfume", display_name="Perfumes")
db.add_all([badge, acrylic, plush, jewelry, perfume])
db.commit()

# Товары
db.add_all([
    models.Product(
        sku="XAV-ACR-01",
        name="Xavier Lightseeker Acrylic",
        price_cents=1500,
        character_id=xavier.id,
        category_id=acrylic.id,
        is_limited=True,
        kind="in_stock"
    ),
    models.Product(
        sku="ZAY-PLS-01",
        name="Zayne Snowman Plush",
        price_cents=2500,
        character_id=zayne.id,
        category_id=plush.id,
        kind="preorder"
    ),
    models.Product(
        sku="RAF-BDG-01",
        name="Rafayel Badge",
        price_cents=500,
        character_id=rafayel.id,
        category_id=badge.id,
        kind="in_stock"
    ),
    models.Product(
        sku="CAL-JWL-01",
        name="Caleb's Promise Pendant",
        price_cents=4500,
        character_id=caleb.id,
        category_id=jewelry.id,
        is_limited=True,
        kind="in_stock"
    ),
    models.Product(
        sku="VAL-JWL-01",
        name="Valko Signet Ring",
        price_cents=5200,
        character_id=valko.id,
        category_id=jewelry.id,
        is_limited=True,
        kind="preorder"
    ),
    models.Product(
        sku="SYL-PRF-01",
        name="Sylus Nightfall Eau de Parfum",
        price_cents=3800,
        character_id=sylus.id,
        category_id=perfume.id,
        kind="preorder"
    ),
    models.Product(
        sku="XAV-PRF-01",
        name="Xavier Starlight Eau de Parfum",
        price_cents=3500,
        character_id=xavier.id,
        category_id=perfume.id,
        kind="preorder"
    ),
    models.Product(
        sku="ZAY-PRF-01",
        name="Zayne Frost Eau de Parfum",
        price_cents=3500,
        character_id=zayne.id,
        category_id=perfume.id,
        kind="preorder"
    ),
])
db.commit()

db.execute(text("""
    CREATE INDEX IF NOT EXISTS idx_products_character_active
    ON products (character_id) WHERE status = 'active';
"""))
db.execute(text("""
    CREATE INDEX IF NOT EXISTS idx_products_category_active
    ON products (category_id) WHERE status = 'active';
"""))
db.execute(text("""
    CREATE INDEX IF NOT EXISTS idx_products_price
    ON products (price_cents);
"""))
db.commit()
print("База данных успешно заполнена тестовыми товарами!")
db.close()