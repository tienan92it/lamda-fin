"""
Moving Average processor for real-time calculations.
Supports SMA (Simple Moving Average) and EMA (Exponential Moving Average).
"""

from collections import deque
from datetime import datetime, timedelta
from typing import Dict, Any, Optional
from common.logger import setup_logger
from common.config import settings

logger = setup_logger(__name__)


class MovingAverageProcessor:
    """Calculates moving averages in real-time."""
    
    def __init__(self, window_seconds: int = None):
        """
        Initialize moving average processor.
        
        Args:
            window_seconds: Size of sliding window in seconds
        """
        self.window_seconds = window_seconds or settings.stream_window_size_seconds
        # Store price data: ticker -> deque of (timestamp, price)
        self.price_data = {}
        # Store EMA values: ticker -> current_ema
        self.ema_values = {}
        logger.info(f"Moving average processor initialized with {self.window_seconds}s window")
    
    def _clean_old_data(self, ticker: str, current_time: datetime) -> None:
        """
        Remove data outside the time window.
        
        Args:
            ticker: Stock ticker symbol
            current_time: Current timestamp
        """
        if ticker not in self.price_data:
            return
        
        cutoff_time = current_time - timedelta(seconds=self.window_seconds)
        
        while self.price_data[ticker] and self.price_data[ticker][0][0] < cutoff_time:
            self.price_data[ticker].popleft()
    
    def calculate_sma(self, ticker: str) -> Optional[float]:
        """
        Calculate Simple Moving Average.
        
        Args:
            ticker: Stock ticker symbol
            
        Returns:
            SMA value or None if insufficient data
        """
        if ticker not in self.price_data or not self.price_data[ticker]:
            return None
        
        prices = [p for _, p in self.price_data[ticker]]
        
        if not prices:
            return None
        
        sma = sum(prices) / len(prices)
        return sma
    
    def calculate_ema(self, ticker: str, price: float, alpha: float = 0.1) -> float:
        """
        Calculate Exponential Moving Average.
        
        Args:
            ticker: Stock ticker symbol
            price: Current price
            alpha: Smoothing factor (0 < alpha <= 1)
            
        Returns:
            EMA value
        """
        if ticker not in self.ema_values:
            # Initialize EMA with first price
            self.ema_values[ticker] = price
            return price
        
        # EMA formula: EMA_t = alpha * price_t + (1 - alpha) * EMA_{t-1}
        current_ema = self.ema_values[ticker]
        new_ema = alpha * price + (1 - alpha) * current_ema
        self.ema_values[ticker] = new_ema
        
        return new_ema
    
    def process(
        self,
        ticker: str,
        price: float,
        timestamp: datetime,
        calculate_both: bool = True
    ) -> Dict[str, Optional[float]]:
        """
        Process a new price and calculate moving averages.
        
        Args:
            ticker: Stock ticker symbol
            price: Current price
            timestamp: Timestamp of the price
            calculate_both: Whether to calculate both SMA and EMA
            
        Returns:
            Dictionary with 'sma' and 'ema' values
        """
        # Initialize ticker data if needed
        if ticker not in self.price_data:
            self.price_data[ticker] = deque()
        
        # Add new data point
        self.price_data[ticker].append((timestamp, price))
        
        # Clean old data
        self._clean_old_data(ticker, timestamp)
        
        result = {}
        
        if calculate_both:
            # Calculate SMA
            sma = self.calculate_sma(ticker)
            result['sma'] = sma
            
            # Calculate EMA
            ema = self.calculate_ema(ticker, price)
            result['ema'] = ema
            
            logger.debug(f"Moving averages calculated for {ticker}", extra={
                'ticker': ticker,
                'sma': sma,
                'ema': ema,
                'price': price,
                'data_points': len(self.price_data[ticker])
            })
        else:
            # Just calculate SMA
            sma = self.calculate_sma(ticker)
            result['sma'] = sma
        
        return result
    
    def get_sma(self, ticker: str) -> Optional[float]:
        """
        Get current SMA for a ticker without processing new data.
        
        Args:
            ticker: Stock ticker symbol
            
        Returns:
            Current SMA value or None
        """
        if ticker not in self.price_data or not self.price_data[ticker]:
            return None
        
        # Clean old data first
        self._clean_old_data(ticker, datetime.now())
        
        return self.calculate_sma(ticker)
    
    def get_ema(self, ticker: str) -> Optional[float]:
        """
        Get current EMA for a ticker.
        
        Args:
            ticker: Stock ticker symbol
            
        Returns:
            Current EMA value or None
        """
        return self.ema_values.get(ticker)
    
    def reset(self, ticker: Optional[str] = None) -> None:
        """
        Reset processor state.
        
        Args:
            ticker: Specific ticker to reset, or None to reset all
        """
        if ticker:
            self.price_data[ticker] = deque()
            self.ema_values.pop(ticker, None)
            logger.info(f"Reset moving average processor for {ticker}")
        else:
            self.price_data.clear()
            self.ema_values.clear()
            logger.info("Reset moving average processor for all tickers")

