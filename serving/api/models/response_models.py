"""
Pydantic models for API responses.
Defines the structure of API response data.
"""

from pydantic import BaseModel, Field
from typing import List, Optional, Dict, Any
from datetime import datetime, date


class PriceData(BaseModel):
    """Price data model."""
    timestamp: datetime
    ticker: str
    open: float
    high: float
    low: float
    close: float
    volume: int


class DailyCandle(BaseModel):
    """Daily candle model."""
    date: date
    ticker: str
    open: float
    high: float
    low: float
    close: float
    adjusted_close: Optional[float] = None
    volume: int


class TechnicalIndicator(BaseModel):
    """Technical indicator model."""
    timestamp: datetime
    ticker: str
    indicator_name: str
    value: float


class DailyIndicators(BaseModel):
    """Daily technical indicators model."""
    date: date
    ticker: str
    sma_20: Optional[float] = None
    sma_50: Optional[float] = None
    sma_200: Optional[float] = None
    ema_12: Optional[float] = None
    ema_26: Optional[float] = None
    rsi_14: Optional[float] = None
    macd: Optional[float] = None
    macd_signal: Optional[float] = None
    macd_histogram: Optional[float] = None
    bollinger_upper: Optional[float] = None
    bollinger_middle: Optional[float] = None
    bollinger_lower: Optional[float] = None
    atr_14: Optional[float] = None
    obv: Optional[int] = None


class MLFeature(BaseModel):
    """ML feature model."""
    date: date
    ticker: str
    feature_name: str
    feature_value: float
    feature_type: str


class StockInfo(BaseModel):
    """Stock information model."""
    ticker: str
    company_name: Optional[str] = None
    sector: Optional[str] = None
    industry: Optional[str] = None
    market_cap: Optional[int] = None
    country: Optional[str] = None
    exchange: Optional[str] = None


class PriceResponse(BaseModel):
    """Response model for price endpoints."""
    ticker: str
    data_points: int
    prices: List[PriceData]


class IndicatorResponse(BaseModel):
    """Response model for indicator endpoints."""
    ticker: str
    indicator_name: str
    data_points: int
    indicators: List[TechnicalIndicator]


class DailyIndicatorsResponse(BaseModel):
    """Response model for daily indicators endpoints."""
    ticker: str
    data_points: int
    indicators: List[DailyIndicators]


class FeaturesResponse(BaseModel):
    """Response model for features endpoints."""
    ticker: str
    feature_count: int
    features: Dict[str, List[MLFeature]]


class HealthResponse(BaseModel):
    """Response model for health check."""
    status: str
    timestamp: datetime
    version: str = "1.0.0"
    services: Dict[str, str]


class ErrorResponse(BaseModel):
    """Response model for errors."""
    error: str
    detail: Optional[str] = None
    timestamp: datetime = Field(default_factory=datetime.now)

