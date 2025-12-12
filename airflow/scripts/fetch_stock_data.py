"""
Stock data fetching and processing script
Fetches data from Alpha Vantage API and stores in PostgreSQL
"""

import os
import sys
import logging
from datetime import datetime
from typing import Dict, List, Any, Optional

# Add scripts directory to path
sys.path.insert(0, os.path.dirname(__file__))

from api_client import get_client
from db_utils import get_db_manager

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class StockDataProcessor:
    """Process and store stock market data"""
    
    def __init__(self):
        """Initialize processor with API client and database manager"""
        try:
            self.api_client = get_client()
            self.db_manager = get_db_manager()
            
            # Ensure table exists (redundancy for robustness)
            self._ensure_table_exists()
            
            logger.info("Initialized StockDataProcessor")
        except Exception as e:
            logger.error(f"Failed to initialize processor: {e}")
            raise

    def _ensure_table_exists(self):
        """Create table if it doesn't exist"""
        query = """
        CREATE TABLE IF NOT EXISTS stock_prices (
            id SERIAL PRIMARY KEY,
            symbol VARCHAR(10) NOT NULL,
            date DATE NOT NULL,
            open_price DECIMAL(10, 2),
            high_price DECIMAL(10, 2),
            low_price DECIMAL(10, 2),
            close_price DECIMAL(10, 2),
            volume BIGINT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            CONSTRAINT unique_symbol_date UNIQUE(symbol, date)
        );
        """
        try:
            with self.db_manager.get_connection() as conn:
                with conn.cursor() as cur:
                    cur.execute(query)
        except Exception as e:
            logger.warning(f"Could not verify table existence: {e}")
    
    def parse_time_series_data(
        self, 
        raw_data: Dict, 
        symbol: str
    ) -> List[Dict[str, Any]]:
        """
        Parse raw API response into structured data
        
        Args:
            raw_data: Raw API response
            symbol: Stock ticker symbol
            
        Returns:
            List of parsed stock data records
        """
        if not raw_data or "Time Series (Daily)" not in raw_data:
            logger.error("Invalid data structure")
            return []
        
        time_series = raw_data["Time Series (Daily)"]
        parsed_data = []
        
        for date_str, values in time_series.items():
            try:
                # Parse and validate data
                record = {
                    'symbol': symbol.upper(),
                    'date': datetime.strptime(date_str, '%Y-%m-%d').date(),
                    'open': self._parse_decimal(values.get('1. open')),
                    'high': self._parse_decimal(values.get('2. high')),
                    'low': self._parse_decimal(values.get('3. low')),
                    'close': self._parse_decimal(values.get('4. close')),
                    'volume': self._parse_integer(values.get('5. volume'))
                }
                
                # Validate required fields
                if self._validate_record(record):
                    parsed_data.append(record)
                else:
                    logger.warning(f"Skipping invalid record for {symbol} on {date_str}")
                    
            except Exception as e:
                logger.error(f"Error parsing record for {date_str}: {e}")
                continue
        
        logger.info(f"Parsed {len(parsed_data)} records for {symbol}")
        return parsed_data
    
    def _parse_decimal(self, value: Any) -> Optional[float]:
        """Parse decimal value with error handling"""
        if value is None:
            return None
        try:
            return float(value)
        except (ValueError, TypeError) as e:
            logger.warning(f"Failed to parse decimal value '{value}': {e}")
            return None
    
    def _parse_integer(self, value: Any) -> Optional[int]:
        """Parse integer value with error handling"""
        if value is None:
            return None
        try:
            return int(float(value))
        except (ValueError, TypeError) as e:
            logger.warning(f"Failed to parse integer value '{value}': {e}")
            return None
    
    def _validate_record(self, record: Dict[str, Any]) -> bool:
        """
        Validate record has required fields and reasonable values
        
        Args:
            record: Stock data record
            
        Returns:
            True if valid, False otherwise
        """
        # Check required fields
        required_fields = ['symbol', 'date', 'close']
        for field in required_fields:
            if record.get(field) is None:
                logger.warning(f"Missing required field: {field}")
                return False
        
        # Validate price values
        price_fields = ['open', 'high', 'low', 'close']
        for field in price_fields:
            value = record.get(field)
            if value is not None and (value <= 0 or value > 1000000):
                logger.warning(f"Invalid {field} value: {value}")
                return False
        
        # Validate volume
        volume = record.get('volume')
        if volume is not None and volume < 0:
            logger.warning(f"Invalid volume value: {volume}")
            return False
        
        # Validate price relationships
        if all(record.get(f) is not None for f in ['high', 'low', 'open', 'close']):
            high = record['high']
            low = record['low']
            open_price = record['open']
            close = record['close']
            
            if not (low <= open_price <= high and low <= close <= high):
                logger.warning(
                    f"Invalid price relationships: "
                    f"low={low}, open={open_price}, close={close}, high={high}"
                )
                return False
        
        return True
    
    def fetch_and_store(self, symbol: str, outputsize: str = "compact") -> Dict[str, Any]:
        """
        Fetch stock data and store in database
        
        Args:
            symbol: Stock ticker symbol
            outputsize: 'compact' or 'full'
            
        Returns:
            Dictionary with execution results
        """
        result = {
            'success': False,
            'symbol': symbol,
            'records_fetched': 0,
            'records_stored': 0,
            'error': None
        }
        
        try:
            # Fetch data from API
            logger.info(f"Fetching data for {symbol}")
            raw_data = self.api_client.get_daily_time_series(symbol, outputsize)
            
            if not raw_data:
                result['error'] = "Failed to fetch data from API"
                logger.error(result['error'])
                return result
            
            # Parse data
            parsed_data = self.parse_time_series_data(raw_data, symbol)
            result['records_fetched'] = len(parsed_data)
            
            if not parsed_data:
                result['error'] = "No valid data to store"
                logger.warning(result['error'])
                return result
            
            # Store in database
            logger.info(f"Storing {len(parsed_data)} records for {symbol}")
            rows_affected = self.db_manager.upsert_stock_data(parsed_data)
            result['records_stored'] = rows_affected
            
            # Validate data quality
            if self.db_manager.validate_data_quality(symbol):
                result['success'] = True
                logger.info(f"Successfully processed {symbol}: {rows_affected} rows affected")
            else:
                result['error'] = "Data quality validation failed"
                logger.warning(result['error'])
            
            return result
            
        except Exception as e:
            result['error'] = str(e)
            logger.error(f"Error processing {symbol}: {e}", exc_info=True)
            return result
    
    def validate_configuration(self) -> bool:
        """
        Validate API and database configuration
        
        Returns:
            True if configuration is valid, False otherwise
        """
        logger.info("Validating configuration...")
        
        # Test API connection
        try:
            if not self.api_client.validate_api_key():
                logger.error("API key validation failed")
                return False
            logger.info("API key validated successfully")
        except Exception as e:
            logger.error(f"API validation error: {e}")
            return False
        
        # Test database connection
        try:
            if not self.db_manager.test_connection():
                logger.error("Database connection test failed")
                return False
            logger.info("Database connection validated successfully")
        except Exception as e:
            logger.error(f"Database validation error: {e}")
            return False
        
        logger.info("Configuration validation successful")
        return True


def main():
    """Main execution function"""
    try:
        # Get stock symbol from environment
        symbol = os.getenv("STOCK_SYMBOL", "AAPL")
        outputsize = os.getenv("STOCK_OUTPUTSIZE", "compact")
        
        logger.info(f"Starting stock data fetch for {symbol}")
        
        # Initialize processor
        processor = StockDataProcessor()
        
        # Validate configuration
        if not processor.validate_configuration():
            logger.error("Configuration validation failed")
            sys.exit(1)
        
        # Fetch and store data
        result = processor.fetch_and_store(symbol, outputsize)
        
        # Log results
        logger.info(f"Execution result: {result}")
        
        if result['success']:
            logger.info("Stock data fetch completed successfully")
            sys.exit(0)
        else:
            logger.error(f"Stock data fetch failed: {result['error']}")
            sys.exit(1)
            
    except Exception as e:
        logger.error(f"Fatal error: {e}", exc_info=True)
        sys.exit(1)


if __name__ == "__main__":
    main()
