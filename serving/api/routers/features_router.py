"""
Features router for serving ML features.
"""

from fastapi import APIRouter, HTTPException, Query
from typing import Optional, List, Dict
from collections import defaultdict
from common.logger import setup_logger
from common.utils.db_utils import db_manager
from serving.api.models.response_models import (
    MLFeature,
    FeaturesResponse
)

logger = setup_logger(__name__)
router = APIRouter(prefix="/features", tags=["features"])


@router.get("/{ticker}", response_model=FeaturesResponse)
async def get_features(
    ticker: str,
    start_date: Optional[str] = Query(default=None, description="Start date (YYYY-MM-DD)"),
    end_date: Optional[str] = Query(default=None, description="End date (YYYY-MM-DD)"),
    feature_type: Optional[str] = Query(default=None, description="Filter by feature type"),
    limit: int = Query(default=100, ge=1, le=1000)
):
    """
    Get ML features for a ticker.
    
    Args:
        ticker: Stock ticker symbol
        start_date: Start date in YYYY-MM-DD format
        end_date: End date in YYYY-MM-DD format
        feature_type: Filter by feature type ('technical', 'fundamental', 'derived')
        limit: Maximum number of records per feature
        
    Returns:
        Features response with all features
    """
    try:
        query = """
        SELECT date, ticker, feature_name, feature_value, feature_type
        FROM ml_features
        WHERE ticker = :ticker
        """
        
        params = {'ticker': ticker}
        
        if start_date:
            query += " AND date >= :start_date"
            params['start_date'] = start_date
        
        if end_date:
            query += " AND date <= :end_date"
            params['end_date'] = end_date
        
        if feature_type:
            query += " AND feature_type = :feature_type"
            params['feature_type'] = feature_type
        
        query += " ORDER BY date DESC, feature_name;"
        
        results = db_manager.execute_query(query, params)
        
        if not results:
            raise HTTPException(status_code=404, detail=f"No features found for {ticker}")
        
        # Group features by feature name
        features_by_name = defaultdict(list)
        for record in results:
            feature = MLFeature(**record)
            features_by_name[feature.feature_name].append(feature)
        
        # Limit each feature list
        for feature_name in features_by_name:
            features_by_name[feature_name] = features_by_name[feature_name][:limit]
        
        total_features = sum(len(features) for features in features_by_name.values())
        
        return FeaturesResponse(
            ticker=ticker,
            feature_count=len(features_by_name),
            features=dict(features_by_name)
        )
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Failed to get features", extra={
            'ticker': ticker,
            'error': str(e)
        })
        raise HTTPException(status_code=500, detail="Internal server error")


@router.get("/{ticker}/latest")
async def get_latest_features(
    ticker: str,
    feature_type: Optional[str] = Query(default=None)
):
    """
    Get the most recent feature values for a ticker.
    
    Args:
        ticker: Stock ticker symbol
        feature_type: Optional filter by feature type
        
    Returns:
        Latest feature values as a dictionary
    """
    try:
        query = """
        SELECT date, ticker, feature_name, feature_value, feature_type
        FROM ml_features
        WHERE ticker = :ticker
          AND date = (SELECT MAX(date) FROM ml_features WHERE ticker = :ticker)
        """
        
        params = {'ticker': ticker}
        
        if feature_type:
            query += " AND feature_type = :feature_type"
            params['feature_type'] = feature_type
        
        query += ";"
        
        results = db_manager.execute_query(query, params)
        
        if not results:
            raise HTTPException(status_code=404, detail=f"No features found for {ticker}")
        
        # Convert to dictionary for easier consumption
        features_dict = {
            record['feature_name']: {
                'value': record['feature_value'],
                'type': record['feature_type'],
                'date': record['date']
            }
            for record in results
        }
        
        return {
            'ticker': ticker,
            'date': results[0]['date'],
            'feature_count': len(features_dict),
            'features': features_dict
        }
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Failed to get latest features", extra={
            'ticker': ticker,
            'error': str(e)
        })
        raise HTTPException(status_code=500, detail="Internal server error")


@router.get("/{ticker}/feature/{feature_name}")
async def get_feature_history(
    ticker: str,
    feature_name: str,
    limit: int = Query(default=100, ge=1, le=1000)
):
    """
    Get historical values for a specific feature.
    
    Args:
        ticker: Stock ticker symbol
        feature_name: Name of the feature
        limit: Maximum number of records
        
    Returns:
        Feature history
    """
    try:
        query = """
        SELECT date, ticker, feature_name, feature_value, feature_type
        FROM ml_features
        WHERE ticker = :ticker
          AND feature_name = :feature_name
        ORDER BY date DESC
        LIMIT :limit;
        """
        
        results = db_manager.execute_query(query, {
            'ticker': ticker,
            'feature_name': feature_name,
            'limit': limit
        })
        
        if not results:
            raise HTTPException(
                status_code=404,
                detail=f"No data found for feature {feature_name} on {ticker}"
            )
        
        features = [MLFeature(**record) for record in results]
        
        return {
            'ticker': ticker,
            'feature_name': feature_name,
            'data_points': len(features),
            'history': features
        }
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Failed to get feature history", extra={
            'ticker': ticker,
            'feature_name': feature_name,
            'error': str(e)
        })
        raise HTTPException(status_code=500, detail="Internal server error")


@router.get("/")
async def list_available_features():
    """
    List all available feature types.
    
    Returns:
        List of unique feature names
    """
    try:
        query = """
        SELECT DISTINCT feature_name, feature_type
        FROM ml_features
        ORDER BY feature_type, feature_name;
        """
        
        results = db_manager.execute_query(query)
        
        # Group by feature type
        features_by_type = defaultdict(list)
        for record in results:
            features_by_type[record['feature_type']].append(record['feature_name'])
        
        return {
            'total_features': len(results),
            'features_by_type': dict(features_by_type)
        }
        
    except Exception as e:
        logger.error(f"Failed to list features", extra={'error': str(e)})
        raise HTTPException(status_code=500, detail="Internal server error")

