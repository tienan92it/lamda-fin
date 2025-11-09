"""
Price router for serving real-time and historical price data.
"""

from fastapi import APIRouter, HTTPException, Query
from typing import Optional, List
from datetime import datetime, timedelta
from common.logger import setup_logger
from common.utils.db_utils import db_manager
from serving.api.models.response_models import (
    PriceData,
    PriceResponse,
    DailyCandle
)

logger = setup_logger(__name__)
router = APIRouter(prefix="/prices", tags=["prices"])


@router.get("/{ticker}/latest", response_model=PriceResponse)
async def get_latest_prices(
    ticker: str,
    limit: int = Query(default=100, ge=1, le=1000, description="Number of records to return")
):
    """
    Get latest real-time prices for a ticker.
    
    Args:
        ticker: Stock ticker symbol
        limit: Number of records to return
        
    Returns:
        Price response with latest prices
    """
    try:
        results = db_manager.get_latest_prices(ticker, limit)
        
        if not results:
            raise HTTPException(status_code=404, detail=f"No price data found for {ticker}")
        
        prices = [PriceData(**record) for record in results]
        
        return PriceResponse(
            ticker=ticker,
            data_points=len(prices),
            prices=prices
        )
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Failed to get latest prices", extra={
            'ticker': ticker,
            'error': str(e)
        })
        raise HTTPException(status_code=500, detail="Internal server error")


@router.get("/{ticker}/realtime", response_model=List[PriceData])
async def get_realtime_prices(
    ticker: str,
    minutes: int = Query(default=60, ge=1, le=1440, description="Minutes of data to return")
):
    """
    Get real-time prices for the last N minutes.
    
    Args:
        ticker: Stock ticker symbol
        minutes: Minutes of historical data
        
    Returns:
        List of price data
    """
    try:
        cutoff_time = datetime.now() - timedelta(minutes=minutes)
        
        query = """
        SELECT timestamp, ticker, open, high, low, close, volume
        FROM price_ticks
        WHERE ticker = :ticker
          AND timestamp >= :cutoff_time
        ORDER BY timestamp DESC;
        """
        
        results = db_manager.execute_query(query, {
            'ticker': ticker,
            'cutoff_time': cutoff_time
        })
        
        if not results:
            raise HTTPException(status_code=404, detail=f"No recent data found for {ticker}")
        
        prices = [PriceData(**record) for record in results]
        return prices
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Failed to get realtime prices", extra={
            'ticker': ticker,
            'error': str(e)
        })
        raise HTTPException(status_code=500, detail="Internal server error")


@router.get("/{ticker}/daily", response_model=List[DailyCandle])
async def get_daily_candles(
    ticker: str,
    start_date: Optional[str] = Query(default=None, description="Start date (YYYY-MM-DD)"),
    end_date: Optional[str] = Query(default=None, description="End date (YYYY-MM-DD)"),
    limit: int = Query(default=100, ge=1, le=1000)
):
    """
    Get daily candles (OHLCV) for a ticker.
    
    Args:
        ticker: Stock ticker symbol
        start_date: Start date in YYYY-MM-DD format
        end_date: End date in YYYY-MM-DD format
        limit: Maximum number of records
        
    Returns:
        List of daily candles
    """
    try:
        query = """
        SELECT date, ticker, open, high, low, close, adjusted_close, volume
        FROM daily_candles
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
            raise HTTPException(status_code=404, detail=f"No daily data found for {ticker}")
        
        candles = [DailyCandle(**record) for record in results]
        return candles
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Failed to get daily candles", extra={
            'ticker': ticker,
            'error': str(e)
        })
        raise HTTPException(status_code=500, detail="Internal server error")


@router.get("/{ticker}/current")
async def get_current_price(ticker: str):
    """
    Get the most recent price for a ticker.
    
    Args:
        ticker: Stock ticker symbol
        
    Returns:
        Current price data
    """
    try:
        query = """
        SELECT timestamp, ticker, open, high, low, close, volume
        FROM price_ticks
        WHERE ticker = :ticker
        ORDER BY timestamp DESC
        LIMIT 1;
        """
        
        results = db_manager.execute_query(query, {'ticker': ticker})
        
        if not results:
            raise HTTPException(status_code=404, detail=f"No price data found for {ticker}")
        
        return PriceData(**results[0])
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Failed to get current price", extra={
            'ticker': ticker,
            'error': str(e)
        })
        raise HTTPException(status_code=500, detail="Internal server error")


@router.get("/")
async def list_available_tickers():
    """
    List all available tickers with price data.
    
    Returns:
        List of ticker symbols
    """
    try:
        query = """
        SELECT DISTINCT ticker
        FROM price_ticks
        ORDER BY ticker;
        """
        
        results = db_manager.execute_query(query)
        tickers = [record['ticker'] for record in results]
        
        return {
            "count": len(tickers),
            "tickers": tickers
        }
        
    except Exception as e:
        logger.error(f"Failed to list tickers", extra={'error': str(e)})
        raise HTTPException(status_code=500, detail="Internal server error")

