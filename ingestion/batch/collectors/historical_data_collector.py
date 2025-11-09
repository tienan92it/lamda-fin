"""
Historical data collector using Alpha Vantage API.
Collects EOD prices and historical data for batch processing.
"""

import requests
import pandas as pd
from datetime import datetime, timedelta
from typing import Optional, List, Dict, Any
import time
from common.config import settings
from common.logger import setup_logger
from common.utils.parquet_utils import parquet_manager
from common.utils.db_utils import db_manager

logger = setup_logger(__name__)

# Rate limiting settings for Alpha Vantage
# Free tier: 5 API calls per minute, 25 calls per day
REQUEST_DELAY = 12  # seconds between requests (5 calls/minute = 1 call per 12 seconds)
RETRY_ATTEMPTS = 3
RETRY_DELAY = 15  # seconds between retries


class HistoricalDataCollector:
    """Collects historical stock data from Alpha Vantage."""
    
    def __init__(self):
        """Initialize the collector."""
        self.api_key = settings.alpha_vantage_api_key
        self.base_url = "https://www.alphavantage.co/query"
        self.tickers = settings.ticker_list
        
        if not self.api_key or self.api_key == "your_api_key_here":
            logger.error("Alpha Vantage API key not configured!")
            raise ValueError("Please set ALPHA_VANTAGE_API_KEY in .env file")
        
        logger.info(f"Historical data collector initialized for tickers: {self.tickers}", extra={
            'api_key_set': bool(self.api_key),
            'ticker_count': len(self.tickers)
        })
    
    def _make_request(self, params: Dict[str, str]) -> Dict[str, Any]:
        """
        Make API request with rate limiting.
        
        Args:
            params: API parameters
            
        Returns:
            API response as dictionary
        """
        params['apikey'] = self.api_key
        
        try:
            response = requests.get(self.base_url, params=params, timeout=30)
            response.raise_for_status()
            data = response.json()
            
            # Debug: log response keys
            logger.debug(f"API response keys: {list(data.keys())}")
            
            # Check for API errors
            if "Error Message" in data:
                logger.error(f"API error: {data['Error Message']}")
                return {}
            
            if "Note" in data:
                logger.warning(f"API rate limit message: {data['Note']}")
                # Wait for rate limit reset
                time.sleep(60)
                return {}
            
            if "Information" in data and "call frequency" in data["Information"]:
                logger.warning(f"Rate limit hit: {data['Information']}")
                time.sleep(60)
                return {}
            
            # Check for daily limit message
            if "Information" in data:
                logger.warning(f"API Information: {data['Information']}")
                return {}
            
            return data
            
        except requests.exceptions.RequestException as e:
            logger.error(f"API request failed", extra={'error': str(e)})
            return {}
        except Exception as e:
            logger.error(f"Unexpected error in API request", extra={'error': str(e)})
            return {}
    
    def collect_historical_prices(
        self,
        ticker: str,
        start_date: Optional[datetime] = None,
        end_date: Optional[datetime] = None,
        outputsize: str = "compact"
    ) -> pd.DataFrame:
        """
        Collect historical price data using Alpha Vantage TIME_SERIES_DAILY (Free Tier).
        
        Args:
            ticker: Stock ticker symbol
            start_date: Start date for filtering (optional)
            end_date: End date for filtering (optional)
            outputsize: 'compact' (last 100 days) or 'full' (20+ years)
            
        Returns:
            DataFrame with historical prices
        """
        logger.info(f"Collecting historical data for {ticker} from Alpha Vantage", extra={
            'ticker': ticker,
            'outputsize': outputsize
        })
        
        # Retry logic for rate limiting
        for attempt in range(RETRY_ATTEMPTS):
            try:
                # Use TIME_SERIES_DAILY (free tier) instead of TIME_SERIES_DAILY_ADJUSTED (premium)
                params = {
                    'function': 'TIME_SERIES_DAILY',
                    'symbol': ticker,
                    'outputsize': outputsize,
                    'datatype': 'json'
                }
                
                data = self._make_request(params)
                
                if not data or 'Time Series (Daily)' not in data:
                    if attempt < RETRY_ATTEMPTS - 1:
                        logger.warning(f"No data for {ticker}, retrying (attempt {attempt + 1}/{RETRY_ATTEMPTS})")
                        time.sleep(RETRY_DELAY)
                        continue
                    logger.warning(f"No data returned for {ticker}")
                    return pd.DataFrame()
                
                # Parse the time series data
                time_series = data['Time Series (Daily)']
                
                # Convert to DataFrame
                df = pd.DataFrame.from_dict(time_series, orient='index')
                df.index = pd.to_datetime(df.index)
                df.reset_index(inplace=True)
                df.rename(columns={'index': 'date'}, inplace=True)
                
                # Rename columns to match our schema (free tier doesn't have adjusted/dividend/split)
                df.rename(columns={
                    '1. open': 'open',
                    '2. high': 'high',
                    '3. low': 'low',
                    '4. close': 'close',
                    '5. volume': 'volume'
                }, inplace=True)
                
                # Convert to numeric
                numeric_cols = ['open', 'high', 'low', 'close', 'volume']
                for col in numeric_cols:
                    if col in df.columns:
                        df[col] = pd.to_numeric(df[col], errors='coerce')
                
                # Add missing columns for schema compatibility
                df['adjusted_close'] = df['close']  # Same as close for free tier
                df['dividend'] = 0  # Not available in free tier
                df['split_coefficient'] = 1  # Not available in free tier
                df['ticker'] = ticker
                
                # Filter by date range if provided
                if start_date:
                    df = df[df['date'] >= start_date]
                if end_date:
                    df = df[df['date'] <= end_date]
                
                # Sort by date
                df = df.sort_values('date')
                
                # Select relevant columns
                columns = ['date', 'ticker', 'open', 'high', 'low', 'close', 
                          'adjusted_close', 'volume', 'dividend', 'split_coefficient']
                df = df[[col for col in columns if col in df.columns]]
                
                logger.info(f"Collected {len(df)} records for {ticker}")
                
                # Rate limiting - Alpha Vantage free tier: 5 calls per minute
                time.sleep(REQUEST_DELAY)
                
                return df
                
            except Exception as e:
                error_msg = str(e)
                if attempt < RETRY_ATTEMPTS - 1:
                    wait_time = RETRY_DELAY * (attempt + 1)
                    logger.warning(f"Error for {ticker}, retrying in {wait_time}s (attempt {attempt + 1}/{RETRY_ATTEMPTS})")
                    time.sleep(wait_time)
                    continue
                else:
                    logger.error(f"Failed to collect historical data for {ticker}", extra={
                        'ticker': ticker,
                        'error': error_msg
                    })
                return pd.DataFrame()
        
        return pd.DataFrame()
    
    def collect_company_info(self, ticker: str, skip_on_error: bool = True) -> Dict[str, Any]:
        """
        Collect company information using Alpha Vantage OVERVIEW function.
        
        Args:
            ticker: Stock ticker symbol
            skip_on_error: Skip if rate limited (to avoid blocking price collection)
            
        Returns:
            Dictionary with company information
        """
        logger.info(f"Collecting company info for {ticker} from Alpha Vantage")
        
        for attempt in range(RETRY_ATTEMPTS):
            try:
                params = {
                    'function': 'OVERVIEW',
                    'symbol': ticker
                }
                
                data = self._make_request(params)
                
                if not data or 'Symbol' not in data:
                    if skip_on_error:
                        logger.warning(f"No company info for {ticker}, using defaults")
                        return {
                            'ticker': ticker,
                            'company_name': ticker,
                            'sector': 'Unknown',
                            'industry': 'Unknown',
                            'market_cap': 0,
                            'country': 'Unknown',
                            'exchange': 'Unknown'
                        }
                    elif attempt < RETRY_ATTEMPTS - 1:
                        time.sleep(RETRY_DELAY)
                        continue
                    return {}
                
                company_data = {
                    'ticker': ticker,
                    'company_name': data.get('Name', ticker),
                    'sector': data.get('Sector', 'Unknown'),
                    'industry': data.get('Industry', 'Unknown'),
                    'market_cap': int(data.get('MarketCapitalization', 0)) if data.get('MarketCapitalization') else 0,
                    'country': data.get('Country', 'Unknown'),
                    'exchange': data.get('Exchange', 'Unknown')
                }
                
                logger.info(f"Collected company info for {ticker}")
                
                # Rate limiting
                time.sleep(REQUEST_DELAY)
                
                return company_data
                
            except Exception as e:
                error_msg = str(e)
                if skip_on_error:
                    logger.warning(f"Error collecting company info for {ticker}, using defaults: {error_msg}")
                    return {
                        'ticker': ticker,
                        'company_name': ticker,
                        'sector': 'Unknown',
                        'industry': 'Unknown',
                        'market_cap': 0,
                        'country': 'Unknown',
                        'exchange': 'Unknown'
                    }
                elif attempt < RETRY_ATTEMPTS - 1:
                    time.sleep(RETRY_DELAY)
                    continue
                
                logger.error(f"Failed to collect company info for {ticker}", extra={
                    'ticker': ticker,
                    'error': error_msg
                })
                return {}
        
        return {}
    
    def save_to_data_lake(self, df: pd.DataFrame, ticker: str, data_type: str = "historical_prices") -> None:
        """
        Save collected data to data lake (MinIO).
        
        Args:
            df: DataFrame to save
            ticker: Stock ticker symbol
            data_type: Type of data being saved
        """
        if df.empty:
            return
        
        try:
            path = parquet_manager.write_dataframe(
                df=df,
                ticker=ticker,
                data_type=data_type,
                timestamp=datetime.now()
            )
            logger.info(f"Saved data to data lake", extra={
                'ticker': ticker,
                'data_type': data_type,
                'path': path,
                'rows': len(df)
            })
        except Exception as e:
            logger.error(f"Failed to save to data lake", extra={
                'ticker': ticker,
                'data_type': data_type,
                'error': str(e)
            })
    
    def save_to_warehouse(self, df: pd.DataFrame) -> None:
        """
        Save collected data to data warehouse.
        
        Args:
            df: DataFrame to save
        """
        if df.empty:
            return
        
        try:
            # Insert into daily_candles table
            records = df.to_dict('records')
            
            # Use :param syntax for SQLAlchemy 2.0 with text()
            query = """
            INSERT INTO daily_candles (date, ticker, open, high, low, close, adjusted_close, volume, dividend, split_coefficient)
            VALUES (:date, :ticker, :open, :high, :low, :close, :adjusted_close, :volume, :dividend, :split_coefficient)
            ON CONFLICT (date, ticker) DO UPDATE
            SET open = EXCLUDED.open,
                high = EXCLUDED.high,
                low = EXCLUDED.low,
                close = EXCLUDED.close,
                adjusted_close = EXCLUDED.adjusted_close,
                volume = EXCLUDED.volume,
                dividend = EXCLUDED.dividend,
                split_coefficient = EXCLUDED.split_coefficient;
            """
            
            db_manager.execute_many(query, records)
            logger.info(f"Saved {len(records)} records to warehouse")
            
        except Exception as e:
            logger.error(f"Failed to save to warehouse", extra={
                'error': str(e),
                'records': len(df)
            })
    
    def save_company_info(self, company_data: Dict[str, Any]) -> None:
        """
        Save company information to warehouse.
        
        Args:
            company_data: Dictionary with company information
        """
        if not company_data:
            return
        
        try:
            # Use :param syntax for SQLAlchemy 2.0 with text()
            query = """
            INSERT INTO stocks (ticker, company_name, sector, industry, market_cap, country, exchange, updated_at)
            VALUES (:ticker, :company_name, :sector, :industry, :market_cap, :country, :exchange, NOW())
            ON CONFLICT (ticker) DO UPDATE
            SET company_name = EXCLUDED.company_name,
                sector = EXCLUDED.sector,
                industry = EXCLUDED.industry,
                market_cap = EXCLUDED.market_cap,
                country = EXCLUDED.country,
                exchange = EXCLUDED.exchange,
                updated_at = NOW();
            """
            
            db_manager.execute_many(query, [company_data])
            logger.info(f"Saved company info for {company_data['ticker']}")
            
        except Exception as e:
            logger.error(f"Failed to save company info", extra={
                'ticker': company_data.get('ticker'),
                'error': str(e)
            })
    
    def run_collection(
        self,
        tickers: Optional[List[str]] = None,
        start_date: Optional[datetime] = None,
        end_date: Optional[datetime] = None,
        skip_company_info: bool = False,
        outputsize: str = "compact"
    ) -> None:
        """
        Run data collection for multiple tickers using Alpha Vantage.
        Note: Free tier allows 5 calls/minute, 25 calls/day.
        
        Args:
            tickers: List of ticker symbols (defaults to configured tickers)
            start_date: Start date for filtering results
            end_date: End date for filtering results
            skip_company_info: Skip company info to save API calls
            outputsize: 'compact' (100 days) or 'full' (20+ years)
        """
        tickers = tickers or self.tickers
        
        # Calculate API calls needed
        calls_per_ticker = 1 if skip_company_info else 2  # price + optional company info
        total_calls = len(tickers) * calls_per_ticker
        estimated_time = total_calls * REQUEST_DELAY / 60  # in minutes
        
        logger.info(f"Starting Alpha Vantage batch collection", extra={
            'ticker_count': len(tickers),
            'skip_company_info': skip_company_info,
            'outputsize': outputsize,
            'estimated_api_calls': total_calls,
            'estimated_time_minutes': round(estimated_time, 1)
        })
        
        if total_calls > 25:
            logger.warning(f"Total API calls ({total_calls}) exceeds free tier daily limit (25)!")
            logger.info("Consider processing fewer tickers or setting skip_company_info=True")
        
        successful = 0
        failed = 0
        
        for idx, ticker in enumerate(tickers, 1):
            try:
                logger.info(f"Processing {ticker} ({idx}/{len(tickers)}) - API calls used: {idx * calls_per_ticker}")
                
                # Ensure ticker exists in stocks table (required for foreign key)
                if skip_company_info:
                    # Insert minimal stock record if skipping company info
                    minimal_stock = {
                        'ticker': ticker,
                        'company_name': ticker,
                        'sector': 'Unknown',
                        'industry': 'Unknown',
                        'market_cap': 0,
                        'country': 'Unknown',
                        'exchange': 'Unknown'
                    }
                    self.save_company_info(minimal_stock)
                else:
                    # Collect company info (optional, costs 1 API call)
                    company_info = self.collect_company_info(ticker, skip_on_error=True)
                    if company_info:
                        self.save_company_info(company_info)
                
                # Collect historical prices (costs 1 API call)
                df = self.collect_historical_prices(ticker, start_date, end_date, outputsize)
                if not df.empty:
                    # Save to both data lake and warehouse
                    self.save_to_data_lake(df, ticker)
                    self.save_to_warehouse(df)
                    successful += 1
                    logger.info(f"✓ Successfully collected {len(df)} records for {ticker}")
                else:
                    failed += 1
                    logger.warning(f"✗ No data collected for {ticker}")
                
            except Exception as e:
                failed += 1
                logger.error(f"✗ Failed to process {ticker}", extra={
                    'ticker': ticker,
                    'error': str(e)
                })
                continue
        
        logger.info(f"Batch collection completed", extra={
            'total': len(tickers),
            'successful': successful,
            'failed': failed,
            'api_calls_used': successful * calls_per_ticker + failed
        })


if __name__ == "__main__":
    # Example usage with rate limit handling
    # Use --skip-company-info to avoid rate limits
    import sys
    
    skip_company_info = "--skip-company-info" in sys.argv or "--skip-info" in sys.argv
    
    if skip_company_info:
        logger.info("Skipping company info collection to avoid rate limits")
    
    collector = HistoricalDataCollector()
    collector.run_collection(skip_company_info=skip_company_info)

