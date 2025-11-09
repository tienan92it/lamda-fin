"""
API connector for fetching real-time price data.
Uses Yahoo Finance for live price polling.
"""

import yfinance as yf
from datetime import datetime
from typing import Dict, Any, List
from common.config import settings
from common.logger import setup_logger
import time

logger = setup_logger(__name__)


class YahooFinanceConnector:
    """Connector for Yahoo Finance real-time data."""
    
    def __init__(self):
        """Initialize the connector."""
        self.tickers = settings.ticker_list
        logger.info(f"Yahoo Finance connector initialized for tickers: {self.tickers}")
    
    def fetch_current_price(self, ticker: str) -> Dict[str, Any]:
        """
        Fetch current price data for a ticker.
        
        Args:
            ticker: Stock ticker symbol
            
        Returns:
            Dictionary with current price data
        """
        try:
            stock = yf.Ticker(ticker)
            
            # Get current data
            data = stock.history(period="1d", interval="1m")
            
            if data.empty:
                logger.warning(f"No current data for {ticker}")
                return {}
            
            # Get the latest row
            latest = data.iloc[-1]
            
            price_data = {
                'timestamp': datetime.now().isoformat(),
                'ticker': ticker,
                'open': float(latest['Open']),
                'high': float(latest['High']),
                'low': float(latest['Low']),
                'close': float(latest['Close']),
                'volume': int(latest['Volume']),
                'source': 'yahoo_finance'
            }
            
            logger.debug(f"Fetched price for {ticker}", extra={'price': price_data['close']})
            return price_data
            
        except Exception as e:
            logger.error(f"Failed to fetch price for {ticker}", extra={
                'ticker': ticker,
                'error': str(e)
            })
            return {}
    
    def fetch_all_tickers(self) -> List[Dict[str, Any]]:
        """
        Fetch current prices for all configured tickers.
        
        Returns:
            List of price data dictionaries
        """
        prices = []
        for ticker in self.tickers:
            price_data = self.fetch_current_price(ticker)
            if price_data:
                prices.append(price_data)
            # Small delay to avoid rate limiting
            time.sleep(0.5)
        
        logger.info(f"Fetched prices for {len(prices)} tickers")
        return prices
    
    def stream_prices(self, callback, interval: int = None):
        """
        Continuously stream prices at specified interval.
        
        Args:
            callback: Function to call with each batch of prices
            interval: Polling interval in seconds (defaults to config value)
        """
        interval = interval or settings.price_fetch_interval_seconds
        
        logger.info(f"Starting price streaming with {interval}s interval")
        
        try:
            while True:
                prices = self.fetch_all_tickers()
                if prices:
                    callback(prices)
                
                time.sleep(interval)
                
        except KeyboardInterrupt:
            logger.info("Price streaming stopped by user")
        except Exception as e:
            logger.error(f"Price streaming error", extra={'error': str(e)})
            raise


class SimulatedDataConnector:
    """Simulated data connector for testing without API calls."""
    
    def __init__(self):
        """Initialize the connector."""
        self.tickers = settings.ticker_list
        self.base_prices = {
            'AAPL': 150.0,
            'GOOGL': 140.0,
            'MSFT': 330.0,
            'AMZN': 145.0,
            'TSLA': 240.0
        }
        logger.info(f"Simulated connector initialized for tickers: {self.tickers}")
    
    def fetch_current_price(self, ticker: str) -> Dict[str, Any]:
        """
        Generate simulated price data for a ticker.
        
        Args:
            ticker: Stock ticker symbol
            
        Returns:
            Dictionary with simulated price data
        """
        import random
        
        base_price = self.base_prices.get(ticker, 100.0)
        
        # Generate random price movement
        change_pct = random.uniform(-0.02, 0.02)  # +/- 2%
        current_price = base_price * (1 + change_pct)
        
        price_data = {
            'timestamp': datetime.now().isoformat(),
            'ticker': ticker,
            'open': current_price * 0.998,
            'high': current_price * 1.005,
            'low': current_price * 0.995,
            'close': current_price,
            'volume': random.randint(100000, 1000000),
            'source': 'simulated'
        }
        
        # Update base price for next iteration (random walk)
        self.base_prices[ticker] = current_price
        
        return price_data
    
    def fetch_all_tickers(self) -> List[Dict[str, Any]]:
        """
        Generate simulated prices for all configured tickers.
        
        Returns:
            List of price data dictionaries
        """
        prices = []
        for ticker in self.tickers:
            price_data = self.fetch_current_price(ticker)
            prices.append(price_data)
        
        logger.debug(f"Generated {len(prices)} simulated prices")
        return prices
    
    def stream_prices(self, callback, interval: int = None):
        """
        Continuously stream simulated prices.
        
        Args:
            callback: Function to call with each batch of prices
            interval: Polling interval in seconds (defaults to config value)
        """
        interval = interval or settings.price_fetch_interval_seconds
        
        logger.info(f"Starting simulated price streaming with {interval}s interval")
        
        try:
            while True:
                prices = self.fetch_all_tickers()
                callback(prices)
                time.sleep(interval)
                
        except KeyboardInterrupt:
            logger.info("Simulated streaming stopped by user")
        except Exception as e:
            logger.error(f"Simulated streaming error", extra={'error': str(e)})
            raise

