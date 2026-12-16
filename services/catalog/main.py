from fastapi import FastAPI, Depends, Response, Query, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from sqlalchemy.orm import Session, joinedload
from typing import List, Optional
from database import engine, Base, get_db
from cache import cache_get, cache_set
import models
import schemas

Base.metadata.create_all(bind=engine)

app = FastAPI(title="LDS Merch Catalog Service")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
    expose_headers=["X-Cache"],
)


@app.get("/health")
def health_check():
    return {"status": "ok", "service": "catalog"}


@app.get("/characters", response_model=List[schemas.CharacterResponse])
def get_characters(db: Session = Depends(get_db)):
    return db.query(models.Character).order_by(models.Character.display_name).all()


@app.get("/categories", response_model=List[schemas.CategoryResponse])
def get_categories(db: Session = Depends(get_db)):
    return db.query(models.Category).order_by(models.Category.display_name).all()


@app.get("/products", response_model=List[schemas.ProductResponse])
def get_products(
    response: Response,
    character_code: Optional[str] = None,
    category_code: Optional[str] = None,
    kind: Optional[str] = None,
    is_limited: Optional[bool] = None,
    q: Optional[str] = None,
    sort_by: str = Query("created_at", pattern="^(created_at|price_asc|price_desc|name)$"),
    limit: int = Query(20, ge=1, le=100),
    offset: int = Query(0, ge=0),
    db: Session = Depends(get_db),
):
    # Ключ кэша зависит от всех параметров запроса
    cache_key = (
        f"catalog:products:{character_code}:{category_code}:{kind}:"
        f"{is_limited}:{q}:{sort_by}:{limit}:{offset}"
    )
    cached = cache_get(cache_key)
    if cached is not None:
        response.headers["X-Cache"] = "HIT"
        return cached

    query = (
        db.query(models.Product)
        .options(joinedload(models.Product.character), joinedload(models.Product.category))
        .filter(models.Product.status == "active")
    )

    if character_code:
        query = query.join(models.Character).filter(models.Character.code == character_code)
    if category_code:
        query = query.join(models.Category).filter(models.Category.code == category_code)
    if kind:
        query = query.filter(models.Product.kind == kind)
    if is_limited is not None:
        query = query.filter(models.Product.is_limited == is_limited)
    if q:
        query = query.filter(models.Product.name.ilike(f"%{q}%"))

    if sort_by == "price_asc":
        query = query.order_by(models.Product.price_cents.asc())
    elif sort_by == "price_desc":
        query = query.order_by(models.Product.price_cents.desc())
    elif sort_by == "name":
        query = query.order_by(models.Product.name.asc())
    else:
        query = query.order_by(models.Product.created_at.desc())

    products = query.offset(offset).limit(limit).all()

    result = [
        {
            "id": str(p.id),
            "sku": p.sku,
            "name": p.name,
            "price_cents": p.price_cents,
            "currency": p.currency,
            "kind": p.kind,
            "is_limited": p.is_limited,
            "character_code": p.character.code if p.character else None,
            "category_code": p.category.code if p.category else None,
        }
        for p in products
    ]

    cache_set(cache_key, result)
    response.headers["X-Cache"] = "MISS"
    return result


@app.get("/products/{product_id}", response_model=schemas.ProductResponse)
def get_product(product_id: str, db: Session = Depends(get_db)):
    p = (
        db.query(models.Product)
        .options(joinedload(models.Product.character), joinedload(models.Product.category))
        .filter(models.Product.id == product_id)
        .first()
    )
    if not p:
        raise HTTPException(status_code=404, detail="Product not found")
    return {
        "id": p.id,
        "sku": p.sku,
        "name": p.name,
        "price_cents": p.price_cents,
        "currency": p.currency,
        "kind": p.kind,
        "is_limited": p.is_limited,
        "character_code": p.character.code if p.character else None,
        "category_code": p.category.code if p.category else None,
    }