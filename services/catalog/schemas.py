from pydantic import BaseModel
from uuid import UUID
from typing import Optional

class CharacterResponse(BaseModel):
    id: UUID
    code: str
    display_name: str

    class Config:
        from_attributes = True

class CategoryResponse(BaseModel):
    id: UUID
    code: str
    display_name: str

    class Config:
        from_attributes = True

class ProductResponse(BaseModel):
    id: UUID
    sku: str
    name: str
    price_cents: int
    currency: str
    kind: str
    is_limited: bool
    character_code: Optional[str] = None
    category_code: Optional[str] = None