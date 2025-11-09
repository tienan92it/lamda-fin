"""
Anomaly detection processor for real-time price monitoring.
Detects unusual price movements and volume spikes.
"""

from collections import deque
from datetime import datetime, timedelta
from typing import Dict, Any, Optional, List
import statistics
from common.logger import setup_logger
from common.config import settings

logger = setup_logger(__name__)


class AnomalyDetector:
    """Detects anomalies in real-time price and volume data."""
    
    def __init__(
        self,
        window_seconds: int = None,
        price_threshold_std: float = 3.0,
        volume_threshold_std: float = 2.5
    ):
        """
        Initialize anomaly detector.
        
        Args:
            window_seconds: Size of sliding window for statistical analysis
            price_threshold_std: Standard deviations for price anomaly
            volume_threshold_std: Standard deviations for volume anomaly
        """
        self.window_seconds = window_seconds or settings.stream_window_size_seconds
        self.price_threshold = price_threshold_std
        self.volume_threshold = volume_threshold_std
        
        # Store historical data: ticker -> deque of (timestamp, price, volume)
        self.historical_data = {}
        
        logger.info(f"Anomaly detector initialized", extra={
            'window_seconds': self.window_seconds,
            'price_threshold': self.price_threshold,
            'volume_threshold': self.volume_threshold
        })
    
    def _clean_old_data(self, ticker: str, current_time: datetime) -> None:
        """
        Remove data outside the time window.
        
        Args:
            ticker: Stock ticker symbol
            current_time: Current timestamp
        """
        if ticker not in self.historical_data:
            return
        
        cutoff_time = current_time - timedelta(seconds=self.window_seconds)
        
        while self.historical_data[ticker] and self.historical_data[ticker][0][0] < cutoff_time:
            self.historical_data[ticker].popleft()
    
    def detect_price_anomaly(self, ticker: str, current_price: float) -> Dict[str, Any]:
        """
        Detect if current price is anomalous.
        
        Args:
            ticker: Stock ticker symbol
            current_price: Current price to check
            
        Returns:
            Dictionary with anomaly detection results
        """
        if ticker not in self.historical_data or len(self.historical_data[ticker]) < 10:
            return {
                'is_anomaly': False,
                'reason': 'insufficient_data'
            }
        
        # Get historical prices
        prices = [p for _, p, _ in self.historical_data[ticker]]
        
        # Calculate statistics
        mean_price = statistics.mean(prices)
        
        try:
            std_price = statistics.stdev(prices)
        except statistics.StatisticsError:
            return {
                'is_anomaly': False,
                'reason': 'insufficient_variance'
            }
        
        # Calculate z-score
        if std_price == 0:
            return {
                'is_anomaly': False,
                'reason': 'zero_variance'
            }
        
        z_score = (current_price - mean_price) / std_price
        
        is_anomaly = abs(z_score) > self.price_threshold
        
        return {
            'is_anomaly': is_anomaly,
            'z_score': z_score,
            'mean_price': mean_price,
            'std_price': std_price,
            'current_price': current_price,
            'threshold': self.price_threshold,
            'type': 'price_spike' if z_score > 0 else 'price_drop'
        }
    
    def detect_volume_anomaly(self, ticker: str, current_volume: int) -> Dict[str, Any]:
        """
        Detect if current volume is anomalous.
        
        Args:
            ticker: Stock ticker symbol
            current_volume: Current volume to check
            
        Returns:
            Dictionary with anomaly detection results
        """
        if ticker not in self.historical_data or len(self.historical_data[ticker]) < 10:
            return {
                'is_anomaly': False,
                'reason': 'insufficient_data'
            }
        
        # Get historical volumes
        volumes = [v for _, _, v in self.historical_data[ticker]]
        
        # Calculate statistics
        mean_volume = statistics.mean(volumes)
        
        try:
            std_volume = statistics.stdev(volumes)
        except statistics.StatisticsError:
            return {
                'is_anomaly': False,
                'reason': 'insufficient_variance'
            }
        
        # Calculate z-score
        if std_volume == 0:
            return {
                'is_anomaly': False,
                'reason': 'zero_variance'
            }
        
        z_score = (current_volume - mean_volume) / std_volume
        
        is_anomaly = z_score > self.volume_threshold  # Only check for volume spikes
        
        return {
            'is_anomaly': is_anomaly,
            'z_score': z_score,
            'mean_volume': mean_volume,
            'std_volume': std_volume,
            'current_volume': current_volume,
            'threshold': self.volume_threshold,
            'type': 'volume_spike'
        }
    
    def detect_rapid_change(
        self,
        ticker: str,
        current_price: float,
        lookback_seconds: int = 10
    ) -> Dict[str, Any]:
        """
        Detect rapid price changes over a short period.
        
        Args:
            ticker: Stock ticker symbol
            current_price: Current price
            lookback_seconds: How many seconds to look back
            
        Returns:
            Dictionary with rapid change detection results
        """
        if ticker not in self.historical_data or len(self.historical_data[ticker]) < 2:
            return {
                'is_rapid_change': False,
                'reason': 'insufficient_data'
            }
        
        current_time = datetime.now()
        lookback_time = current_time - timedelta(seconds=lookback_seconds)
        
        # Get prices within lookback period
        recent_prices = [p for ts, p, _ in self.historical_data[ticker] if ts >= lookback_time]
        
        if not recent_prices:
            return {
                'is_rapid_change': False,
                'reason': 'no_recent_data'
            }
        
        oldest_price = recent_prices[0]
        price_change_pct = ((current_price - oldest_price) / oldest_price) * 100
        
        # Consider > 5% change in 10 seconds as rapid
        is_rapid = abs(price_change_pct) > 5.0
        
        return {
            'is_rapid_change': is_rapid,
            'price_change_pct': price_change_pct,
            'old_price': oldest_price,
            'new_price': current_price,
            'time_period_seconds': lookback_seconds,
            'type': 'rapid_increase' if price_change_pct > 0 else 'rapid_decrease'
        }
    
    def process(
        self,
        ticker: str,
        price: float,
        volume: int,
        timestamp: datetime
    ) -> Dict[str, Any]:
        """
        Process new data and detect all types of anomalies.
        
        Args:
            ticker: Stock ticker symbol
            price: Current price
            volume: Current volume
            timestamp: Timestamp of the data
            
        Returns:
            Dictionary with all anomaly detection results
        """
        # Initialize ticker data if needed
        if ticker not in self.historical_data:
            self.historical_data[ticker] = deque()
        
        # Detect anomalies before adding new data
        price_anomaly = self.detect_price_anomaly(ticker, price)
        volume_anomaly = self.detect_volume_anomaly(ticker, volume)
        rapid_change = self.detect_rapid_change(ticker, price)
        
        # Add new data point
        self.historical_data[ticker].append((timestamp, price, volume))
        
        # Clean old data
        self._clean_old_data(ticker, timestamp)
        
        # Compile results
        anomalies = []
        if price_anomaly.get('is_anomaly'):
            anomalies.append({
                'type': 'price_anomaly',
                'details': price_anomaly
            })
        
        if volume_anomaly.get('is_anomaly'):
            anomalies.append({
                'type': 'volume_anomaly',
                'details': volume_anomaly
            })
        
        if rapid_change.get('is_rapid_change'):
            anomalies.append({
                'type': 'rapid_change',
                'details': rapid_change
            })
        
        result = {
            'ticker': ticker,
            'timestamp': timestamp.isoformat(),
            'has_anomaly': len(anomalies) > 0,
            'anomaly_count': len(anomalies),
            'anomalies': anomalies,
            'current_price': price,
            'current_volume': volume
        }
        
        if anomalies:
            logger.warning(f"Anomalies detected for {ticker}", extra={
                'ticker': ticker,
                'anomaly_count': len(anomalies),
                'types': [a['type'] for a in anomalies]
            })
        
        return result
    
    def reset(self, ticker: Optional[str] = None) -> None:
        """
        Reset detector state.
        
        Args:
            ticker: Specific ticker to reset, or None to reset all
        """
        if ticker:
            self.historical_data[ticker] = deque()
            logger.info(f"Reset anomaly detector for {ticker}")
        else:
            self.historical_data.clear()
            logger.info("Reset anomaly detector for all tickers")

