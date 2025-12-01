"""
Database utility functions for PostgreSQL/TimescaleDB operations.
Provides connection management and common database operations.
"""

import re
from contextlib import contextmanager
from typing import Generator, List, Dict, Any, Optional, Tuple

import psycopg2
from psycopg2.extras import execute_batch, execute_values
from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker, Session
from sqlalchemy.pool import QueuePool

from common.config import settings
from common.logger import setup_logger

logger = setup_logger(__name__)


class QueryParser:
    """Handles parsing and transformation of SQL queries for batch operations."""
    
    @staticmethod
    def parse_insert_query(query: str) -> Tuple[str, str]:
        """
        Parse INSERT query to extract table name and ON CONFLICT clause.
        
        Args:
            query: SQL INSERT query string
            
        Returns:
            Tuple of (table_name, conflict_clause)
            
        Raises:
            ValueError: If query cannot be parsed
        """
        # Extract table name
        table_match = re.search(r'INSERT\s+INTO\s+(\w+)', query, re.IGNORECASE)
        if not table_match:
            raise ValueError(f"Cannot parse table name from query: {query[:100]}")
        
        table_name = table_match.group(1)
        
        # Extract ON CONFLICT clause if exists
        conflict_clause = ''
        conflict_match = re.search(r'(ON\s+CONFLICT.*)', query, re.IGNORECASE | re.DOTALL)
        if conflict_match:
            conflict_clause = conflict_match.group(1).strip()
        
        return table_name, conflict_clause
    
    @staticmethod
    def build_batch_insert_query(table_name: str, columns: List[str], conflict_clause: str = '') -> str:
        """
        Build optimized INSERT query for batch operations using execute_values.
        
        Args:
            table_name: Name of the target table
            columns: List of column names
            conflict_clause: Optional ON CONFLICT clause
            
        Returns:
            Formatted INSERT query for execute_values
        """
        cols_str = ', '.join(columns)
        query = f"INSERT INTO {table_name} ({cols_str}) VALUES %s"
        
        if conflict_clause:
            query += f" {conflict_clause}"
        
        return query


class DataTransformer:
    """Handles data transformation for batch operations."""
    
    @staticmethod
    def extract_columns_and_values(data: List[Dict[str, Any]]) -> Tuple[List[str], List[List[Any]]]:
        """
        Extract column names and values from list of dictionaries.
        
        Args:
            data: List of dictionaries with data to insert
            
        Returns:
            Tuple of (column_names, list_of_value_tuples)
            
        Raises:
            ValueError: If data is empty or malformed
        """
        if not data:
            raise ValueError("Data list cannot be empty")
        
        # Extract column names from first record (preserves insertion order in Python 3.7+)
        columns = list(data[0].keys())
        
        # Ensure all records have the same keys
        for i, record in enumerate(data):
            if set(record.keys()) != set(columns):
                missing = set(columns) - set(record.keys())
                extra = set(record.keys()) - set(columns)
                raise ValueError(
                    f"Record {i} has inconsistent keys. "
                    f"Missing: {missing}, Extra: {extra}"
                )
        
        # Convert to list of value tuples in column order
        # Using tuples instead of lists for psycopg2 compatibility
        values = [tuple(record[col] for col in columns) for record in data]
        
        # Validate all rows have the same number of values
        expected_length = len(columns)
        for i, row in enumerate(values):
            if len(row) != expected_length:
                raise ValueError(
                    f"Row {i} has {len(row)} values but expected {expected_length}. "
                    f"Columns: {columns}"
                )
        
        return columns, values


class DatabaseManager:
    """
    Manages database connections and operations.
    Provides high-performance batch operations using PostgreSQL-specific optimizations.
    """
    
    # Configuration constants
    DEFAULT_POOL_SIZE = 10
    DEFAULT_MAX_OVERFLOW = 20
    DEFAULT_BATCH_PAGE_SIZE = 1000
    
    def __init__(self):
        """Initialize database manager with SQLAlchemy engine and helper utilities."""
        self.engine = create_engine(
            settings.database_url,
            poolclass=QueuePool,
            pool_size=self.DEFAULT_POOL_SIZE,
            max_overflow=self.DEFAULT_MAX_OVERFLOW,
            pool_pre_ping=True,
            echo=False
        )
        self.SessionLocal = sessionmaker(
            autocommit=False,
            autoflush=False,
            bind=self.engine
        )
        
        # Initialize helper utilities
        self.query_parser = QueryParser()
        self.data_transformer = DataTransformer()
        
        logger.info("Database manager initialized", extra={
            'database_url': settings.database_url.split('@')[1] if '@' in settings.database_url else 'unknown',
            'pool_size': self.DEFAULT_POOL_SIZE,
            'max_overflow': self.DEFAULT_MAX_OVERFLOW
        })
    
    @contextmanager
    def get_session(self) -> Generator[Session, None, None]:
        """
        Get a database session with automatic cleanup.
        
        Yields:
            SQLAlchemy Session
            
        Raises:
            Exception: Any database errors during session operations
        """
        session = self.SessionLocal()
        try:
            yield session
            session.commit()
        except Exception as e:
            session.rollback()
            logger.error("Database session error", extra={'error': str(e)})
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
            
        Raises:
            Exception: Any database errors during query execution
        """
        with self.get_session() as session:
            result = session.execute(text(query), params or {})
            if result.returns_rows:
                columns = result.keys()
                return [dict(zip(columns, row)) for row in result.fetchall()]
            return []
    
    def execute_many(self, query: str, data: List[Dict[str, Any]]) -> None:
        """
        Execute high-performance batch insert using psycopg2's execute_values.
        
        This method provides 50-100x better performance than standard executemany()
        by using PostgreSQL-specific batch insert optimization.
        
        Args:
            query: SQL INSERT query with named parameters
            data: List of dictionaries with parameter values
            
        Raises:
            ValueError: If query cannot be parsed or data is invalid
            psycopg2.Error: Database errors during execution
        """
        if not data:
            logger.debug("Skipping execute_many: empty data list")
            return
        
        try:
            # Transform data using helper
            columns, values = self.data_transformer.extract_columns_and_values(data)
            
            # Parse query using helper
            table_name, conflict_clause = self.query_parser.parse_insert_query(query)
            
            # Build optimized query
            optimized_query = self.query_parser.build_batch_insert_query(
                table_name, columns, conflict_clause
            )
            
            # Debug logging
            logger.debug("Executing batch insert", extra={
                'table': table_name,
                'columns': columns,
                'num_records': len(data),
                'query': optimized_query[:200]  # First 200 chars
            })
            
            # Execute batch operation
            self._execute_batch_insert(optimized_query, values)
            
            logger.debug("Batch insert completed", extra={
                'table': table_name,
                'records': len(data),
                'columns': len(columns)
            })
            
        except ValueError as e:
            logger.error("Invalid query or data format", extra={
                'error': str(e),
                'data_count': len(data)
            })
            raise
        except Exception as e:
            logger.error("Batch insert failed", extra={
                'error': str(e),
                'error_type': type(e).__name__,
                'data_count': len(data)
            })
            raise
    
    def _execute_batch_insert(self, query: str, values: List[tuple]) -> None:
        """
        Execute the actual batch insert using raw psycopg2 connection.
        
        Args:
            query: Formatted query for execute_values
            values: List of value tuples to insert
            
        Raises:
            psycopg2.Error: Database errors during execution
        """
        conn = self.engine.raw_connection()
        try:
            with conn.cursor() as cursor:
                logger.debug("About to execute_values", extra={
                    'query_preview': query[:300],
                    'num_records': len(values),
                    'num_columns': len(values[0]) if values else 0,
                    'first_record_sample': str(values[0][:3]) if values else 'N/A'
                })
                
                # Let psycopg2 auto-generate template from tuples
                execute_values(
                    cursor,
                    query,
                    values,
                    page_size=self.DEFAULT_BATCH_PAGE_SIZE
                )
                
                logger.debug("execute_values completed successfully")
            conn.commit()
            logger.debug("Transaction committed")
        except Exception as e:
            conn.rollback()
            logger.error("Batch insert execution failed", extra={
                'error': str(e),
                'error_type': type(e).__name__,
                'query_preview': query[:200]
            })
            raise
        finally:
            conn.close()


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

