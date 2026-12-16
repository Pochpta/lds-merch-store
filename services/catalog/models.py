import uuid
from sqlalchemy import Column, String, Integer, ForeignKey, Boolean, DateTime, Index, text
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import relationship
from datetime import datetime
from database import Base

class Character(Base):
    __tablename__ = "characters"
    
    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    code = Column(String(32), unique=True, nullable=False, index=True)
    display_name = Column(String(64), nullable=False)
    
    products = relationship("Product", back_populates="character")

class Category(Base):
    __tablename__ = "categories"
    
    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    code = Column(String(32), unique=True, nullable=False, index=True)
    display_name = Column(String(64), nullable=False)
    
    products = relationship("Product", back_populates="category")

class Product(Base):
    __tablename__ = "products"
    
    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    sku = Column(String(64), unique=True, nullable=False, index=True)
    name = Column(String(255), nullable=False)
    price_cents = Column(Integer, nullable=False)
    currency = Column(String(3), default="USD")
    kind = Column(String(16), nullable=False, default="in_stock")  # in_stock | preorder
    is_limited = Column(Boolean, default=False)
    status = Column(String(16), default="active")
    created_at = Column(DateTime, default=datetime.utcnow)
    
    character_id = Column(UUID(as_uuid=True), ForeignKey("characters.id"))
    category_id = Column(UUID(as_uuid=True), ForeignKey("categories.id"))
    
    character = relationship("Character", back_populates="products")
    category = relationship("Category", back_populates="products")

    __table_args__ = (
        Index("idx_products_character_active", "character_id", postgresql_where=text("status = 'active'")),
        Index("idx_products_category_active", "category_id", postgresql_where=text("status = 'active'")),
        Index("idx_products_price", "price_cents"),
    )