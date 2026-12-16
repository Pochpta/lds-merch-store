import os
from sqlalchemy import create_engine
from sqlalchemy.orm import declarative_base, sessionmaker

# Берем URL базы данных из переменных окружения (Docker Compose)
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://lds_user:lds_password@catalog-db:5432/catalog_db")

engine = create_engine(DATABASE_URL)
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
Base = declarative_base()

# Зависимость для получения сессии БД в эндпоинтах
def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()