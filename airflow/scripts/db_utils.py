"""
Database utilities for PostgreSQL operations
Handles connections, queries, and data persistence
"""

import os
import logging
from typing import List, Dict, Optional, Any
from contextlib import contextmanager
import psycopg2
from psycopg2.extras import execute_values
from psycopg2.extensions import ISOLATION_LEVEL_AUTOCOMMIT

logger = logging.getLogger(__name__)


class DatabaseManager:
    """Manager for PostgreSQL database operations"""
    
    def __init__(
        self,
        host: str,
        port: int,
        database: str,
        user: str,
        password: str
    ):
        """
        Initialize database manager
        
        Args:
            host: Database host
            port: Database port
            database: Database name
            user: Database user
            password: Database password
        """
        self.connection_params = {
            "host": host,
            "port": port,
            "database": database,
            "user": user,
            "password": password
        }
        
    @contextmanager
    def get_connection(self):
        """
        Context manager for database connections
        
        Yields:
            psycopg2 connection object
        """
        conn = None
        try:
            conn = psycopg2.connect(**self.connection_params)
            yield conn
            conn.commit()
        except Exception as e:
            if conn:
                conn.rollback()
            logger.error(f"Database error: {e}")
            raise
        finally:
            if conn:
                conn.close()
    
    def test_connection(self) -> bool:
        """
        Test database connection
        
        Returns:
            True if connection successful, False otherwise
        """
        try:
            with self.get_connection() as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT 1")
                    result = cur.fetchone()
                    return result[0] == 1
        except Exception as e:
            logger.error(f"Connection test failed: {e}")
            return False
    
    def upsert_stock_data(self, stock_data: List[Dict[str, Any]]) -> int:
        """
        Insert or update stock data in bulk
        
        Args:
            stock_data: List of dictionaries containing stock data
            
        Returns:
            Number of rows affected
        """
        if not stock_data:
            logger.warning("No data to upsert")
            return 0
        
        query = """
            INSERT INTO stock_prices (
                symbol, date, open_price, high_price, 
                low_price, close_price, volume
            ) VALUES %s
            ON CONFLICT (symbol, date) 
            DO UPDATE SET
                open_price = EXCLUDED.open_price,
                high_price = EXCLUDED.high_price,
                low_price = EXCLUDED.low_price,
                close_price = EXCLUDED.close_price,
                volume = EXCLUDED.volume,
                updated_at = CURRENT_TIMESTAMP
        """
        
        try:
            with self.get_connection() as conn:
                with conn.cursor() as cur:
                    # Prepare data tuples
                    values = [
                        (
                            row['symbol'],
                            row['date'],
                            row['open'],
                            row['high'],
                            row['low'],
                            row['close'],
                            row['volume']
                        )
                        for row in stock_data
                    ]
                    
                    # Execute bulk upsert
                    execute_values(cur, query, values)
                    rows_affected = cur.rowcount
                    
                    logger.info(f"Upserted {rows_affected} rows")
                    return rows_affected
                    
        except psycopg2.IntegrityError as e:
            logger.error(f"Integrity error during upsert: {e}")
            raise
        except psycopg2.DatabaseError as e:
            logger.error(f"Database error during upsert: {e}")
            raise
        except Exception as e:
            logger.error(f"Unexpected error during upsert: {e}")
            raise
    
    def get_latest_date(self, symbol: str) -> Optional[str]:
        """
        Get the latest date for a given symbol
        
        Args:
            symbol: Stock ticker symbol
            
        Returns:
            Latest date as string or None if no data exists
        """
        query = """
            SELECT MAX(date) 
            FROM stock_prices 
            WHERE symbol = %s
        """
        
        try:
            with self.get_connection() as conn:
                with conn.cursor() as cur:
                    cur.execute(query, (symbol,))
                    result = cur.fetchone()
                    
                    if result and result[0]:
                        return result[0].strftime('%Y-%m-%d')
                    return None
                    
        except Exception as e:
            logger.error(f"Error getting latest date for {symbol}: {e}")
            return None
    
    def get_record_count(self, symbol: Optional[str] = None) -> int:
        """
        Get count of records in stock_prices table
        
        Args:
            symbol: Optional stock symbol to filter by
            
        Returns:
            Number of records
        """
        if symbol:
            query = "SELECT COUNT(*) FROM stock_prices WHERE symbol = %s"
            params = (symbol,)
        else:
            query = "SELECT COUNT(*) FROM stock_prices"
            params = None
        
        try:
            with self.get_connection() as conn:
                with conn.cursor() as cur:
                    if params:
                        cur.execute(query, params)
                    else:
                        cur.execute(query)
                    result = cur.fetchone()
                    return result[0] if result else 0
                    
        except Exception as e:
            logger.error(f"Error getting record count: {e}")
            return 0
    
    def validate_data_quality(self, symbol: str, min_records: int = 1) -> bool:
        """
        Validate data quality for a symbol
        
        Args:
            symbol: Stock ticker symbol
            min_records: Minimum number of records expected
            
        Returns:
            True if data quality is acceptable, False otherwise
        """
        query = """
            SELECT 
                COUNT(*) as total_records,
                COUNT(CASE WHEN close_price IS NULL THEN 1 END) as null_close,
                COUNT(CASE WHEN volume IS NULL THEN 1 END) as null_volume
            FROM stock_prices
            WHERE symbol = %s
        """
        
        try:
            with self.get_connection() as conn:
                with conn.cursor() as cur:
                    cur.execute(query, (symbol,))
                    result = cur.fetchone()
                    
                    if not result:
                        return False
                    
                    total, null_close, null_volume = result
                    
                    if total < min_records:
                        logger.warning(f"Insufficient records for {symbol}: {total} < {min_records}")
                        return False
                    
                    if null_close > 0:
                        logger.warning(f"Found {null_close} records with null close_price for {symbol}")
                        return False
                    
                    logger.info(f"Data quality validation passed for {symbol}")
                    return True
                    
        except Exception as e:
            logger.error(f"Error validating data quality: {e}")
            return False


def get_db_manager() -> DatabaseManager:
    """
    Factory function to create DatabaseManager from environment variables
    
    Returns:
        Configured DatabaseManager instance
    """
    required_vars = ["PG_HOST", "PG_PORT", "PG_DB", "PG_USER", "PG_PASSWORD"]
    missing_vars = [var for var in required_vars if not os.getenv(var)]
    
    if missing_vars:
        raise ValueError(f"Missing required environment variables: {', '.join(missing_vars)}")
    
    return DatabaseManager(
        host=os.getenv("PG_HOST"),
        port=int(os.getenv("PG_PORT", "5432")),
        database=os.getenv("PG_DB"),
        user=os.getenv("PG_USER"),
        password=os.getenv("PG_PASSWORD")
    )
