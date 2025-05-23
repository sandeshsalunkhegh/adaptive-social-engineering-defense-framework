# scripts/init_db.py
import asyncio
from src.database.connection_manager import create_db_and_tables
from src.utils.logger import get_logger # Use our custom logger

logger = get_logger(__name__)

async def initialize_database():
    """
    Initializes the database schema by creating all tables defined in models.py.
    This script should be run once during application setup or migration.
    """
    logger.info("Starting database initialization...")
    try:
        await create_db_and_tables()
        logger.info("Database tables created successfully (or already exist).")
    except Exception as e:
        logger.error(f"Failed to initialize database: {e}", exc_info=True)
        # Re-raise the exception to indicate failure in an automated environment
        raise

if __name__ == "__main__":
    # To run this script:
    # python scripts/init_db.py
    # Ensure your .env file is configured with DATABASE_URL
    asyncio.run(initialize_database())
