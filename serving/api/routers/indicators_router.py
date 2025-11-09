"""
Indicators router for serving technical indicators.
"""

from fastapi import APIRouter, HTTPException, Query
from typing import Optional, List
from datetime import datetime
from common.logger import setup_logger
from common.utils.db_utils import db_manager
from serving.api.models.response_models import (
    TechnicalIndicator,
    IndicatorResponse,
    DailyIndicators,
    DailyIndicatorsResponse
)

logger = setup_logger(__name__)
router = APIRouter(prefix="/indicators", tags=["indicators"])


@router.get("/{ticker}/realtime/{indicator_name}", response_model=IndicatorResponse)
async def get_realtime_indicator(
    ticker: str,
    indicator_name: str,
    limit: int = Query(default=100, ge=1, le=1000)
):
    """
    Get real-time indicator values for a ticker.
    
    Args:
        ticker: Stock ticker symbol
        indicator_name: Name of the indicator (e.g., 'vwap_1min', 'sma_1min')
        limit: Number of records to return
        
    Returns:
        Indicator response with values
    """
    try:
        results = db_manager.get_indicators(
            ticker=ticker,
            indicator_name=indicator_name
        )
        
        if not results:
            raise HTTPException(
                status_code=404,
                detail=f"No indicator data found for {ticker}/{indicator_name}"
            )
        
        # Limit results
        results = results[:limit]
        
        indicators = [TechnicalIndicator(**record) for record in results]
        
        return IndicatorResponse(
            ticker=ticker,
            indicator_name=indicator_name,
            data_points=len(indicators),
            indicators=indicators
        )
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Failed to get realtime indicator", extra={
            'ticker': ticker,
            'indicator_name': indicator_name,
            'error': str(e)
        })
        raise HTTPException(status_code=500, detail="Internal server error")


@router.get("/{ticker}/daily", response_model=DailyIndicatorsResponse)
async def get_daily_indicators(
    ticker: str,
    start_date: Optional[str] = Query(default=None, description="Start date (YYYY-MM-DD)"),
    end_date: Optional[str] = Query(default=None, description="End date (YYYY-MM-DD)"),
    limit: int = Query(default=100, ge=1, le=1000)
):
    """
    Get daily technical indicators for a ticker.
    
    Args:
        ticker: Stock ticker symbol
        start_date: Start date in YYYY-MM-DD format
        end_date: End date in YYYY-MM-DD format
        limit: Maximum number of records
        
    Returns:
        Daily indicators response
    """
    try:
        query = """
        SELECT date, ticker, sma_20, sma_50, sma_200, ema_12, ema_26, 
               rsi_14, macd, macd_signal, macd_histogram,
               bollinger_upper, bollinger_middle, bollinger_lower, atr_14, obv
        FROM technical_indicators_warehouse
        WHERE ticker = :ticker
        """
        
        params = {'ticker': ticker}
        
        if start_date:
            query += " AND date >= :start_date"
            params['start_date'] = start_date
        
        if end_date:
            query += " AND date <= :end_date"
            params['end_date'] = end_date
        
        query += " ORDER BY date DESC LIMIT :limit;"
        params['limit'] = limit
        
        results = db_manager.execute_query(query, params)
        
        if not results:
            raise HTTPException(status_code=404, detail=f"No indicator data found for {ticker}")
        
        indicators = [DailyIndicators(**record) for record in results]
        
        return DailyIndicatorsResponse(
            ticker=ticker,
            data_points=len(indicators),
            indicators=indicators
        )
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Failed to get daily indicators", extra={
            'ticker': ticker,
            'error': str(e)
        })
        raise HTTPException(status_code=500, detail="Internal server error")


@router.get("/{ticker}/latest")
async def get_latest_indicators(ticker: str):
    """
    Get the most recent indicator values for a ticker.
    
    Args:
        ticker: Stock ticker symbol
        
    Returns:
        Latest indicator values
    """
    try:
        query = """
        SELECT date, ticker, sma_20, sma_50, sma_200, ema_12, ema_26, 
               rsi_14, macd, macd_signal, macd_histogram,
               bollinger_upper, bollinger_middle, bollinger_lower, atr_14, obv
        FROM technical_indicators_warehouse
        WHERE ticker = :ticker
        ORDER BY date DESC
        LIMIT 1;
        """
        
        results = db_manager.execute_query(query, {'ticker': ticker})
        
        if not results:
            raise HTTPException(status_code=404, detail=f"No indicator data found for {ticker}")
        
        return DailyIndicators(**results[0])
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Failed to get latest indicators", extra={
            'ticker': ticker,
            'error': str(e)
        })
        raise HTTPException(status_code=500, detail="Internal server error")


@router.get("/available")
async def list_available_indicators():
    """
    List all available indicator types.
    
    Returns:
        List of indicator names and descriptions
    """
    indicators = {
        "realtime": [
            {"name": "vwap_1min", "description": "Volume Weighted Average Price (1 minute)"},
            {"name": "sma_1min", "description": "Simple Moving Average (1 minute)"},
            {"name": "ema_1min", "description": "Exponential Moving Average (1 minute)"}
        ],
        "daily": [
            {"name": "sma_20", "description": "20-day Simple Moving Average"},
            {"name": "sma_50", "description": "50-day Simple Moving Average"},
            {"name": "sma_200", "description": "200-day Simple Moving Average"},
            {"name": "ema_12", "description": "12-day Exponential Moving Average"},
            {"name": "ema_26", "description": "26-day Exponential Moving Average"},
            {"name": "rsi_14", "description": "14-day Relative Strength Index"},
            {"name": "macd", "description": "MACD Line"},
            {"name": "macd_signal", "description": "MACD Signal Line"},
            {"name": "bollinger_upper", "description": "Upper Bollinger Band"},
            {"name": "bollinger_lower", "description": "Lower Bollinger Band"},
            {"name": "atr_14", "description": "14-day Average True Range"},
            {"name": "obv", "description": "On-Balance Volume"}
        ]
    }
    
    return indicators

