"""
Database utility functions for PostgreSQL/TimescaleDB operations.
Provides connection management and common database operations.
"""

from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker, Session
from sqlalchemy.pool import QueuePool
from contextlib import contextmanager
from typing import Generator, List, Dict, Any, Optional
import psycopg2
from psycopg2.extras import execute_batch
from common.config import settings
from common.logger import setup_logger

logger = setup_logger(__name__)


class DatabaseManager:
    """Manages database connections and operations."""
    
    def __init__(self):
        """Initialize database manager with SQLAlchemy engine."""
        self.engine = create_engine(
            settings.database_url,
            poolclass=QueuePool,
            pool_size=10,
            max_overflow=20,
            pool_pre_ping=True,
            echo=False
        )
        self.SessionLocal = sessionmaker(
            autocommit=False,
            autoflush=False,
            bind=self.engine
        )
        logger.info("Database manager initialized", extra={
            'database_url': settings.database_url.split('@')[1] if '@' in settings.database_url else 'unknown'
        })
    
    @contextmanager
    def get_session(self) -> Generator[Session, None, None]:
        """
        Get a database session with automatic cleanup.
        
        Yields:
            SQLAlchemy Session
        """
        session = self.SessionLocal()
        try:
            yield session
            session.commit()
        except Exception as e:
            session.rollback()
            logger.error(f"Database session error", extra={'error': str(e)})
            raise
        finally:
            session.close()
    
    def execute_query(self, query: str, params: Optional[Dict[str, Any]] = None) -> List[Dict[str, Any]]:
        """
        Execute a SQL query and return results.
        
        Args:
            query: SQL query string
            params: Query parameters
            
        Returns:
            List of dictionaries representing rows
        """
        with self.get_session() as session:
            result = session.execute(text(query), params or {})
            if result.returns_rows:
                columns = result.keys()
                return [dict(zip(columns, row)) for row in result.fetchall()]
            return []
    
    def execute_many(self, query: str, data: List[Dict[str, Any]]) -> None:
        """
        Execute a query multiple times with different data.
        
        Args:
            query: SQL query string with named parameters
            data: List of dictionaries with parameter values
        """
        with self.get_session() as session:
            session.execute(text(query), data)


class TimescaleDBManager(DatabaseManager):
    """Specialized manager for TimescaleDB operations."""
    
    def insert_prices_batch(self, prices: List[Dict[str, Any]]) -> None:
        """
        Batch insert price data into TimescaleDB.
        
        Args:
            prices: List of price dictionaries with keys: timestamp, ticker, price, volume
        """
        if not prices:
            return
        
        # Use :param syntax for SQLAlchemy 2.0
        query = """
        INSERT INTO price_ticks (timestamp, ticker, open, high, low, close, volume, buy_volume, sell_volume)
        VALUES (:timestamp, :ticker, :open, :high, :low, :close, :volume, :buy_volume, :sell_volume)
        ON CONFLICT (timestamp, ticker) DO UPDATE
        SET open = EXCLUDED.open,
            high = EXCLUDED.high,
            low = EXCLUDED.low,
            close = EXCLUDED.close,
            volume = EXCLUDED.volume,
            buy_volume = EXCLUDED.buy_volume,
            sell_volume = EXCLUDED.sell_volume;
        """
        
        try:
            self.execute_many(query, prices)
            logger.info(f"Inserted {len(prices)} price records")
        except Exception as e:
            logger.error(f"Failed to insert prices", extra={'error': str(e), 'count': len(prices)})
            raise
    
    def insert_indicators_batch(self, indicators: List[Dict[str, Any]]) -> None:
        """
        Batch insert technical indicators into TimescaleDB.
        
        Args:
            indicators: List of indicator dictionaries
        """
        if not indicators:
            return
        
        # Use :param syntax for SQLAlchemy 2.0
        query = """
        INSERT INTO technical_indicators (timestamp, ticker, indicator_name, value)
        VALUES (:timestamp, :ticker, :indicator_name, :value)
        ON CONFLICT (timestamp, ticker, indicator_name) DO UPDATE
        SET value = EXCLUDED.value;
        """
        
        try:
            self.execute_many(query, indicators)
            logger.info(f"Inserted {len(indicators)} indicator records")
        except Exception as e:
            logger.error(f"Failed to insert indicators", extra={'error': str(e), 'count': len(indicators)})
            raise
    
    def get_latest_prices(self, ticker: str, limit: int = 100) -> List[Dict[str, Any]]:
        """
        Get latest prices for a ticker.
        
        Args:
            ticker: Stock ticker symbol
            limit: Number of records to return
            
        Returns:
            List of price records
        """
        query = """
        SELECT timestamp, ticker, open, high, low, close, volume
        FROM price_ticks
        WHERE ticker = :ticker
        ORDER BY timestamp DESC
        LIMIT :limit;
        """
        return self.execute_query(query, {'ticker': ticker, 'limit': limit})
    
    def get_indicators(
        self,
        ticker: str,
        indicator_name: str,
        start_time: Optional[str] = None,
        end_time: Optional[str] = None
    ) -> List[Dict[str, Any]]:
        """
        Get technical indicators for a ticker.
        
        Args:
            ticker: Stock ticker symbol
            indicator_name: Name of the indicator
            start_time: Start timestamp (ISO format)
            end_time: End timestamp (ISO format)
            
        Returns:
            List of indicator records
        """
        query = """
        SELECT timestamp, ticker, indicator_name, value
        FROM technical_indicators
        WHERE ticker = :ticker AND indicator_name = :indicator_name
        """
        
        params = {'ticker': ticker, 'indicator_name': indicator_name}
        
        if start_time:
            query += " AND timestamp >= :start_time"
            params['start_time'] = start_time
        
        if end_time:
            query += " AND timestamp <= :end_time"
            params['end_time'] = end_time
        
        query += " ORDER BY timestamp DESC;"
        
        return self.execute_query(query, params)


# Global database manager instances
db_manager = TimescaleDBManager()

