"""
Trades router for serving real-time trade data and order flow analytics.
"""

from fastapi import APIRouter, HTTPException, Query
from typing import Optional, List
from datetime import datetime, timedelta
from common.logger import setup_logger
from common.utils.db_utils import db_manager

logger = setup_logger(__name__)
router = APIRouter(prefix="/trades", tags=["trades"])


@router.get("/{ticker}/recent")
async def get_recent_trades(
    ticker: str,
    limit: int = Query(default=100, ge=1, le=1000, description="Number of trades to return"),
    side: Optional[str] = Query(default=None, description="Filter by side: 'buy' or 'sell'")
):
    """
    Get recent trades for a ticker.
    
    Args:
        ticker: Trading symbol
        limit: Number of trades
        side: Optional filter by trade side
        
    Returns:
        List of recent trades
    """
    try:
        query = """
        SELECT timestamp, ticker, trade_id, price, quantity, quote_quantity, 
               is_buyer_maker, side
        FROM trades
        WHERE ticker = :ticker
        """
        
        params = {'ticker': ticker}
        
        if side:
            query += " AND side = :side"
            params['side'] = side
        
        query += " ORDER BY timestamp DESC LIMIT :limit;"
        params['limit'] = limit
        
        results = db_manager.execute_query(query, params)
        
        if not results:
            raise HTTPException(status_code=404, detail=f"No trades found for {ticker}")
        
        return results
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Failed to get trades", extra={'ticker': ticker, 'error': str(e)})
        raise HTTPException(status_code=500, detail="Internal server error")


@router.get("/{ticker}/orderflow")
async def get_orderflow(
    ticker: str,
    minutes: int = Query(default=60, ge=1, le=1440, description="Minutes of data")
):
    """
    Get order flow aggregations for a ticker.
    
    Args:
        ticker: Trading symbol
        minutes: Minutes of historical data
        
    Returns:
        Order flow metrics
    """
    try:
        cutoff_time = datetime.now() - timedelta(minutes=minutes)
        
        query = """
        SELECT timestamp, ticker, window_size, total_trades, buy_trades, sell_trades,
               total_volume, buy_volume, sell_volume, volume_delta,
               ROUND(vwap::numeric, 2) as vwap,
               ROUND(buy_vwap::numeric, 2) as buy_vwap,
               ROUND(sell_vwap::numeric, 2) as sell_vwap,
               ROUND(buy_sell_ratio::numeric, 3) as buy_sell_ratio,
               ROUND(volume_imbalance::numeric, 4) as volume_imbalance
        FROM trade_aggregations
        WHERE ticker = :ticker
          AND timestamp >= :cutoff_time
        ORDER BY timestamp DESC;
        """
        
        results = db_manager.execute_query(query, {
            'ticker': ticker,
            'cutoff_time': cutoff_time
        })
        
        if not results:
            raise HTTPException(status_code=404, detail=f"No order flow data found for {ticker}")
        
        return {
            'ticker': ticker,
            'data_points': len(results),
            'time_range_minutes': minutes,
            'orderflow': results
        }
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Failed to get orderflow", extra={'ticker': ticker, 'error': str(e)})
        raise HTTPException(status_code=500, detail="Internal server error")


@router.get("/{ticker}/orderbook")
async def get_orderbook(
    ticker: str,
    depth: int = Query(default=20, ge=5, le=20, description="Order book depth levels")
):
    """
    Get current order book snapshot for a ticker.
    
    Args:
        ticker: Trading symbol
        depth: Number of levels to return
        
    Returns:
        Current order book state
    """
    try:
        query = """
        SELECT timestamp, ticker, best_bid_price, best_bid_volume, 
               best_ask_price, best_ask_volume, bid_volume_l1_5, ask_volume_l1_5,
               bid_prices, bid_volumes, ask_prices, ask_volumes,
               ROUND(spread::numeric, 2) as spread,
               ROUND(spread_pct::numeric, 4) as spread_pct,
               ROUND(mid_price::numeric, 2) as mid_price,
               ROUND(imbalance::numeric, 4) as imbalance
        FROM orderbook_snapshots
        WHERE ticker = :ticker
        ORDER BY timestamp DESC
        LIMIT 1;
        """
        
        results = db_manager.execute_query(query, {'ticker': ticker})
        
        if not results:
            raise HTTPException(status_code=404, detail=f"No order book data found for {ticker}")
        
        orderbook = results[0]
        
        # Limit bid/ask arrays to requested depth
        if orderbook.get('bid_prices'):
            orderbook['bid_prices'] = orderbook['bid_prices'][:depth]
            orderbook['bid_volumes'] = orderbook['bid_volumes'][:depth]
        if orderbook.get('ask_prices'):
            orderbook['ask_prices'] = orderbook['ask_prices'][:depth]
            orderbook['ask_volumes'] = orderbook['ask_volumes'][:depth]
        
        return orderbook
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Failed to get orderbook", extra={'ticker': ticker, 'error': str(e)})
        raise HTTPException(status_code=500, detail="Internal server error")


@router.get("/{ticker}/orderbook/history")
async def get_orderbook_history(
    ticker: str,
    minutes: int = Query(default=30, ge=1, le=60, description="Minutes of history")
):
    """
    Get historical order book metrics for a ticker.
    
    Args:
        ticker: Trading symbol
        minutes: Minutes of historical data
        
    Returns:
        Order book metrics history
    """
    try:
        cutoff_time = datetime.now() - timedelta(minutes=minutes)
        
        query = """
        SELECT timestamp, ticker,
               ROUND(best_bid_price::numeric, 2) as best_bid_price,
               ROUND(best_ask_price::numeric, 2) as best_ask_price,
               ROUND(spread::numeric, 2) as spread,
               ROUND(spread_pct::numeric, 4) as spread_pct,
               ROUND(mid_price::numeric, 2) as mid_price,
               ROUND(imbalance::numeric, 4) as imbalance,
               ROUND(bid_volume_l1_5::numeric, 2) as bid_volume_l1_5,
               ROUND(ask_volume_l1_5::numeric, 2) as ask_volume_l1_5
        FROM orderbook_snapshots
        WHERE ticker = :ticker
          AND timestamp >= :cutoff_time
        ORDER BY timestamp DESC;
        """
        
        results = db_manager.execute_query(query, {
            'ticker': ticker,
            'cutoff_time': cutoff_time
        })
        
        if not results:
            raise HTTPException(status_code=404, detail=f"No orderbook history for {ticker}")
        
        return {
            'ticker': ticker,
            'data_points': len(results),
            'time_range_minutes': minutes,
            'history': results
        }
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Failed to get orderbook history", extra={'ticker': ticker, 'error': str(e)})
        raise HTTPException(status_code=500, detail="Internal server error")


@router.get("/{ticker}/volume-profile")
async def get_volume_profile(
    ticker: str,
    minutes: int = Query(default=60, ge=1, le=1440)
):
    """
    Get volume profile (buy/sell breakdown) for a ticker.
    
    Args:
        ticker: Trading symbol
        minutes: Minutes of data
        
    Returns:
        Volume profile with buy/sell breakdown
    """
    try:
        cutoff_time = datetime.now() - timedelta(minutes=minutes)
        
        query = """
        SELECT 
            timestamp,
            ticker,
            total_volume,
            buy_volume,
            sell_volume,
            volume_delta,
            ROUND(volume_imbalance::numeric, 4) as volume_imbalance,
            ROUND((buy_volume::numeric / NULLIF(total_volume, 0) * 100), 2) as buy_pct,
            ROUND((sell_volume::numeric / NULLIF(total_volume, 0) * 100), 2) as sell_pct
        FROM trade_aggregations
        WHERE ticker = :ticker
          AND timestamp >= :cutoff_time
        ORDER BY timestamp DESC;
        """
        
        results = db_manager.execute_query(query, {
            'ticker': ticker,
            'cutoff_time': cutoff_time
        })
        
        if not results:
            raise HTTPException(status_code=404, detail=f"No volume profile data for {ticker}")
        
        # Calculate summary
        total_buy = sum(r['buy_volume'] for r in results)
        total_sell = sum(r['sell_volume'] for r in results)
        total = total_buy + total_sell
        
        return {
            'ticker': ticker,
            'time_range_minutes': minutes,
            'summary': {
                'total_volume': total,
                'buy_volume': total_buy,
                'sell_volume': total_sell,
                'buy_percentage': round(total_buy / total * 100, 2) if total > 0 else 0,
                'sell_percentage': round(total_sell / total * 100, 2) if total > 0 else 0,
                'net_delta': total_buy - total_sell
            },
            'data_points': len(results),
            'timeline': results
        }
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Failed to get volume profile", extra={'ticker': ticker, 'error': str(e)})
        raise HTTPException(status_code=500, detail="Internal server error")

