"""
Storage configuration and initialization.
Handles database setup and table creation.
"""

from sqlalchemy import text
from common.utils.db_utils import db_manager
from common.logger import setup_logger
import os

logger = setup_logger(__name__)


def init_database():
    """Initialize database with schemas."""
    logger.info("Initializing database schemas")
    
    schema_dir = os.path.join(os.path.dirname(__file__), '..', 'schemas')
    
    # Execute timeseries schema
    timeseries_schema_path = os.path.join(schema_dir, 'timeseries_schema.sql')
    if os.path.exists(timeseries_schema_path):
        with open(timeseries_schema_path, 'r') as f:
            sql = f.read()
            try:
                with db_manager.get_session() as session:
                    # Split by semicolon and execute each statement
                    statements = [s.strip() for s in sql.split(';') if s.strip()]
                    for statement in statements:
                        if statement and not statement.startswith('--'):
                            session.execute(text(statement))
                logger.info("TimescaleDB schema initialized successfully")
            except Exception as e:
                logger.error(f"Failed to initialize timeseries schema: {e}")
                raise
    
    # Execute warehouse schema
    warehouse_schema_path = os.path.join(schema_dir, 'warehouse_schema.sql')
    if os.path.exists(warehouse_schema_path):
        with open(warehouse_schema_path, 'r') as f:
            sql = f.read()
            try:
                with db_manager.get_session() as session:
                    statements = [s.strip() for s in sql.split(';') if s.strip()]
                    for statement in statements:
                        if statement and not statement.startswith('--'):
                            session.execute(text(statement))
                logger.info("Warehouse schema initialized successfully")
            except Exception as e:
                logger.error(f"Failed to initialize warehouse schema: {e}")
                raise
    
    logger.info("Database initialization complete")


if __name__ == "__main__":
    init_database()

