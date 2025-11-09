"""
VWAP (Volume Weighted Average Price) processor.
Calculates real-time VWAP over sliding windows.
"""

from collections import deque
from datetime import datetime, timedelta
from typing import Dict, Any, Optional
from common.logger import setup_logger
from common.config import settings

logger = setup_logger(__name__)


class VWAPProcessor:
    """Calculates Volume Weighted Average Price in real-time."""
    
    def __init__(self, window_seconds: int = None):
        """
        Initialize VWAP processor.
        
        Args:
            window_seconds: Size of sliding window in seconds
        """
        self.window_seconds = window_seconds or settings.stream_window_size_seconds
        # Store price/volume data: ticker -> deque of (timestamp, price, volume)
        self.price_data = {}
        logger.info(f"VWAP processor initialized with {self.window_seconds}s window")
    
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
    
    def process(self, ticker: str, price: float, volume: int, timestamp: datetime) -> Optional[float]:
        """
        Process a new price tick and calculate VWAP.
        
        Args:
            ticker: Stock ticker symbol
            price: Current price
            volume: Current volume
            timestamp: Timestamp of the price
            
        Returns:
            Current VWAP value or None if insufficient data
        """
        # Initialize ticker data if needed
        if ticker not in self.price_data:
            self.price_data[ticker] = deque()
        
        # Add new data point
        self.price_data[ticker].append((timestamp, price, volume))
        
        # Clean old data
        self._clean_old_data(ticker, timestamp)
        
        # Calculate VWAP
        if not self.price_data[ticker]:
            return None
        
        total_pv = sum(p * v for _, p, v in self.price_data[ticker])
        total_volume = sum(v for _, _, v in self.price_data[ticker])
        
        if total_volume == 0:
            return None
        
        vwap = total_pv / total_volume
        
        logger.debug(f"VWAP calculated for {ticker}", extra={
            'ticker': ticker,
            'vwap': vwap,
            'data_points': len(self.price_data[ticker]),
            'total_volume': total_volume
        })
        
        return vwap
    
    def get_vwap(self, ticker: str) -> Optional[float]:
        """
        Get current VWAP for a ticker without processing new data.
        
        Args:
            ticker: Stock ticker symbol
            
        Returns:
            Current VWAP value or None
        """
        if ticker not in self.price_data or not self.price_data[ticker]:
            return None
        
        # Clean old data first
        self._clean_old_data(ticker, datetime.now())
        
        if not self.price_data[ticker]:
            return None
        
        total_pv = sum(p * v for _, p, v in self.price_data[ticker])
        total_volume = sum(v for _, _, v in self.price_data[ticker])
        
        if total_volume == 0:
            return None
        
        return total_pv / total_volume
    
    def reset(self, ticker: Optional[str] = None) -> None:
        """
        Reset processor state.
        
        Args:
            ticker: Specific ticker to reset, or None to reset all
        """
        if ticker:
            self.price_data[ticker] = deque()
            logger.info(f"Reset VWAP processor for {ticker}")
        else:
            self.price_data.clear()
            logger.info("Reset VWAP processor for all tickers")

