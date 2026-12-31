# src/database/connection_manager.py
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession, async_sessionmaker
from sqlalchemy.orm import declarative_base # For declarative models
from typing import AsyncGenerator
from sqlmodel import SQLModel
from sqlalchemy import text
from sqlalchemy import inspect

from src.config.settings import settings
from src.utils.logger import get_logger

logger = get_logger(__name__)

# Base for SQLAlchemy declarative models
# SQLModel models automatically inherit from a compatible base, but this is explicitly good practice.
Base = declarative_base()

# Create an asynchronous engine
# The 'asyncpg' part in the DATABASE_URL (e.g., postgresql+asyncpg://) is crucial for async
engine = create_async_engine(settings.DATABASE_URL, echo=settings.DEBUG_MODE)

# Create an async sessionmaker
AsyncSessionLocal = async_sessionmaker(
    autocommit=False,
    autoflush=False,
    bind=engine,
    class_=AsyncSession, # Use AsyncSession for async operations
    expire_on_commit=False # Prevents objects from expiring after commit, useful for continued use
)

COMMUNICATION_RECORD_MIGRATIONS = {
    "message_metadata": "TEXT",
    "topic_drift_details": "TEXT",
    "content_analysis_score": "FLOAT",
    "content_anomalies_detected": "TEXT",
    "sentiment_details": "TEXT",
    "intent_recognition_details": "TEXT",
    "llm_analysis_anomalies": "TEXT",
    "image_deepfake_details": "TEXT",
    "voice_deepfake_details": "TEXT",
    "video_deepfake_details": "TEXT",
    "deepfake_diagnostics": "TEXT",
    "last_error": "TEXT",
}

def _migrate_communication_record_columns(sync_conn):
    """Add columns introduced after an existing database was created."""
    inspector = inspect(sync_conn)
    table_name = "communicationrecord"
    if table_name not in inspector.get_table_names():
        return

    existing_columns = {
        column["name"] for column in inspector.get_columns(table_name)
    }
    for column_name, column_type in COMMUNICATION_RECORD_MIGRATIONS.items():
        if column_name not in existing_columns:
            sync_conn.execute(text(
                f'ALTER TABLE "{table_name}" ADD COLUMN "{column_name}" {column_type}'
            ))

async def create_db_and_tables():
    """
    Creates database tables based on models defined in models.py.
    This is typically run once on application startup or via Alembic migrations.
    """
    logger.info("Creating database tables if they don't exist...")
    # Import models here to ensure they are registered with Base.metadata
    from src.database.models import CommunicationRecord, ThreatEvent # Import all models

    async with engine.begin() as conn:
        # Pass the metadata from one of your SQLModel classes or Base directly
        # If using SQLModel, models implicitly register with a common metadata.
        # Use Base.metadata if you defined a shared Base, otherwise SQLModel.metadata
        await conn.run_sync(SQLModel.metadata.create_all)
        await conn.run_sync(_migrate_communication_record_columns)
    logger.info("Database tables checked/created.")

async def get_session() -> AsyncGenerator[AsyncSession, None]:
    """
    Asynchronous dependency for FastAPI and other async components to get a database session.
    Yields an async session and ensures it's closed afterwards.
    """
    async with AsyncSessionLocal() as session:
        try:
            yield session
        finally:
            await session.close()

# Example of how to use it for initial setup (e.g., in main.py)
# async def main():
#     await create_db_and_tables()
#
# if __name__ == "__main__":
#     import asyncio
#     asyncio.run(main())
