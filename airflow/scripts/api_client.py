"""
API Client for Alpha Vantage Stock Market Data
Handles API requests with rate limiting, retries, and error handling
"""

import os
import time
import logging
from typing import Dict, Optional
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

logger = logging.getLogger(__name__)


class AlphaVantageClient:
    """Client for interacting with Alpha Vantage API"""
    
    BASE_URL = "https://www.alphavantage.co/query"
    MAX_RETRIES = 3
    BACKOFF_FACTOR = 2
    RATE_LIMIT_DELAY = 12  # 5 requests per minute = 12 seconds between requests
    
    def __init__(self, api_key: str):
        """
        Initialize Alpha Vantage client
        
        Args:
            api_key: Alpha Vantage API key
        """
        if not api_key:
            raise ValueError("API key is required")
        
        self.api_key = api_key
        self.session = self._create_session()
        self.last_request_time = 0
        
    def _create_session(self) -> requests.Session:
        """Create requests session with retry logic"""
        session = requests.Session()
        
        retry_strategy = Retry(
            total=self.MAX_RETRIES,
            backoff_factor=self.BACKOFF_FACTOR,
            status_forcelist=[429, 500, 502, 503, 504],
            allowed_methods=["GET"]
        )
        
        adapter = HTTPAdapter(max_retries=retry_strategy)
        session.mount("http://", adapter)
        session.mount("https://", adapter)
        
        return session
    
    def _rate_limit(self):
        """Implement rate limiting to respect API constraints"""
        current_time = time.time()
        time_since_last_request = current_time - self.last_request_time
        
        if time_since_last_request < self.RATE_LIMIT_DELAY:
            sleep_time = self.RATE_LIMIT_DELAY - time_since_last_request
            logger.info(f"Rate limiting: sleeping for {sleep_time:.2f} seconds")
            time.sleep(sleep_time)
        
        self.last_request_time = time.time()
    
    def get_daily_time_series(self, symbol: str, outputsize: str = "compact") -> Optional[Dict]:
        """
        Fetch daily time series data for a stock symbol
        
        Args:
            symbol: Stock ticker symbol (e.g., 'AAPL')
            outputsize: 'compact' (last 100 data points) or 'full' (20+ years)
            
        Returns:
            Dictionary containing time series data or None if error
        """
        self._rate_limit()
        
        params = {
            "function": "TIME_SERIES_DAILY",
            "symbol": symbol,
            "outputsize": outputsize,
            "apikey": self.api_key
        }
        
        try:
            logger.info(f"Fetching daily time series for {symbol}")
            response = self.session.get(
                self.BASE_URL,
                params=params,
                timeout=30
            )
            response.raise_for_status()
            
            data = response.json()
            
            # Check for API error messages
            if "Error Message" in data:
                logger.error(f"API Error: {data['Error Message']}")
                return None
            
            if "Note" in data:
                logger.warning(f"API Note: {data['Note']}")
                # Rate limit hit - wait and retry
                time.sleep(60)
                return self.get_daily_time_series(symbol, outputsize)
            
            if "Information" in data:
                logger.warning(f"API Information: {data['Information']}")
                return None
            
            # Validate response structure
            if "Time Series (Daily)" not in data:
                logger.error(f"Unexpected response structure: {list(data.keys())}")
                return None
            
            logger.info(f"Successfully fetched data for {symbol}")
            return data
            
        except requests.exceptions.Timeout:
            logger.error(f"Request timeout for {symbol}")
            return None
        except requests.exceptions.ConnectionError:
            logger.error(f"Connection error for {symbol}")
            return None
        except requests.exceptions.HTTPError as e:
            logger.error(f"HTTP error for {symbol}: {e}")
            return None
        except requests.exceptions.RequestException as e:
            logger.error(f"Request error for {symbol}: {e}")
            return None
        except ValueError as e:
            logger.error(f"JSON decode error for {symbol}: {e}")
            return None
        except Exception as e:
            logger.error(f"Unexpected error for {symbol}: {e}")
            return None
    
    def validate_api_key(self) -> bool:
        """
        Validate API key by making a test request
        
        Returns:
            True if API key is valid, False otherwise
        """
        try:
            data = self.get_daily_time_series("AAPL", outputsize="compact")
            return data is not None
        except Exception as e:
            logger.error(f"API key validation failed: {e}")
            return False


def get_client() -> AlphaVantageClient:
    """
    Factory function to create API client from environment variables
    
    Returns:
        Configured AlphaVantageClient instance
    """
    api_key = os.getenv("STOCK_API_KEY")
    if not api_key:
        raise ValueError("STOCK_API_KEY environment variable not set")
    
    return AlphaVantageClient(api_key)
