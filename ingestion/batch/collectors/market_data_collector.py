"""
Market data collector using Alpha Vantage API.
Collects additional market data and fundamentals.
"""

import requests
import pandas as pd
from datetime import datetime
from typing import Optional, Dict, Any
from common.config import settings
from common.logger import setup_logger
from common.utils.parquet_utils import parquet_manager
from common.utils.db_utils import db_manager
import time

logger = setup_logger(__name__)


class AlphaVantageCollector:
    """Collects market data from Alpha Vantage API."""
    
    def __init__(self):
        """Initialize the collector."""
        self.api_key = settings.alpha_vantage_api_key
        self.base_url = "https://www.alphavantage.co/query"
        self.rate_limit_delay = 12  # Free tier: 5 calls per minute
        
        if not self.api_key or self.api_key == "your_api_key_here":
            logger.warning("Alpha Vantage API key not configured. Collector will not function.")
        else:
            logger.info("Alpha Vantage collector initialized")
    
    def _make_request(self, params: Dict[str, str]) -> Dict[str, Any]:
        """
        Make API request with rate limiting.
        
        Args:
            params: API parameters
            
        Returns:
            API response as dictionary
        """
        if not self.api_key or self.api_key == "your_api_key_here":
            logger.error("Alpha Vantage API key not configured")
            return {}
        
        params['apikey'] = self.api_key
        
        try:
            response = requests.get(self.base_url, params=params, timeout=30)
            response.raise_for_status()
            data = response.json()
            
            # Check for API errors
            if "Error Message" in data:
                logger.error(f"API error: {data['Error Message']}")
                return {}
            
            if "Note" in data:
                logger.warning(f"API rate limit message: {data['Note']}")
                time.sleep(60)  # Wait for rate limit reset
                return {}
            
            # Rate limiting
            time.sleep(self.rate_limit_delay)
            
            return data
            
        except requests.exceptions.RequestException as e:
            logger.error(f"API request failed", extra={'error': str(e)})
            return {}
    
    def collect_intraday_data(
        self,
        ticker: str,
        interval: str = "1min"
    ) -> pd.DataFrame:
        """
        Collect intraday price data.
        
        Args:
            ticker: Stock ticker symbol
            interval: Time interval ('1min', '5min', '15min', '30min', '60min')
            
        Returns:
            DataFrame with intraday prices
        """
        logger.info(f"Collecting intraday data for {ticker}", extra={
            'ticker': ticker,
            'interval': interval
        })
        
        params = {
            'function': 'TIME_SERIES_INTRADAY',
            'symbol': ticker,
            'interval': interval,
            'outputsize': 'full'
        }
        
        data = self._make_request(params)
        
        if not data or f'Time Series ({interval})' not in data:
            logger.warning(f"No intraday data returned for {ticker}")
            return pd.DataFrame()
        
        # Parse data
        time_series = data[f'Time Series ({interval})']
        df = pd.DataFrame.from_dict(time_series, orient='index')
        
        # Rename columns
        df.columns = ['open', 'high', 'low', 'close', 'volume']
        df.index = pd.to_datetime(df.index)
        df.reset_index(inplace=True)
        df.rename(columns={'index': 'timestamp'}, inplace=True)
        
        # Add ticker
        df['ticker'] = ticker
        
        # Convert to numeric
        for col in ['open', 'high', 'low', 'close', 'volume']:
            df[col] = pd.to_numeric(df[col])
        
        logger.info(f"Collected {len(df)} intraday records for {ticker}")
        return df
    
    def collect_company_overview(self, ticker: str) -> Dict[str, Any]:
        """
        Collect company overview and fundamental data.
        
        Args:
            ticker: Stock ticker symbol
            
        Returns:
            Dictionary with company overview
        """
        logger.info(f"Collecting company overview for {ticker}")
        
        params = {
            'function': 'OVERVIEW',
            'symbol': ticker
        }
        
        data = self._make_request(params)
        
        if not data or 'Symbol' not in data:
            logger.warning(f"No company overview returned for {ticker}")
            return {}
        
        logger.info(f"Collected company overview for {ticker}")
        return data
    
    def collect_income_statement(self, ticker: str) -> pd.DataFrame:
        """
        Collect income statement data.
        
        Args:
            ticker: Stock ticker symbol
            
        Returns:
            DataFrame with income statement data
        """
        logger.info(f"Collecting income statement for {ticker}")
        
        params = {
            'function': 'INCOME_STATEMENT',
            'symbol': ticker
        }
        
        data = self._make_request(params)
        
        if not data or 'annualReports' not in data:
            logger.warning(f"No income statement returned for {ticker}")
            return pd.DataFrame()
        
        # Parse annual reports
        df = pd.DataFrame(data['annualReports'])
        df['ticker'] = ticker
        df['period_type'] = 'FY'
        
        logger.info(f"Collected {len(df)} income statement records for {ticker}")
        return df
    
    def save_fundamentals_to_warehouse(
        self,
        overview: Dict[str, Any],
        income_df: pd.DataFrame
    ) -> None:
        """
        Save fundamental data to warehouse.
        
        Args:
            overview: Company overview dictionary
            income_df: Income statement DataFrame
        """
        if overview:
            try:
                # Update stocks table with overview data
                company_data = {
                    'ticker': overview.get('Symbol'),
                    'name': overview.get('Name'),
                    'asset_type': 'stock',
                    'sector': overview.get('Sector'),
                    'industry': overview.get('Industry'),
                    'market_cap': overview.get('MarketCapitalization', 0),
                    'country': overview.get('Country'),
                    'exchange': overview.get('Exchange')
                }
                
                # Use :param syntax for SQLAlchemy 2.0
                query = """
                INSERT INTO tickers (ticker, name, asset_type, sector, industry, market_cap, country, exchange, updated_at)
                VALUES (:ticker, :name, :asset_type, :sector, :industry, :market_cap, :country, :exchange, NOW())
                ON CONFLICT (ticker) DO UPDATE
                SET name = EXCLUDED.name,
                    asset_type = EXCLUDED.asset_type,
                    sector = EXCLUDED.sector,
                    industry = EXCLUDED.industry,
                    market_cap = EXCLUDED.market_cap,
                    country = EXCLUDED.country,
                    exchange = EXCLUDED.exchange,
                    updated_at = NOW();
                """
                
                db_manager.execute_many(query, [company_data])
                logger.info(f"Saved company overview for {overview.get('Symbol')}")
                
            except Exception as e:
                logger.error(f"Failed to save company overview", extra={'error': str(e)})
        
        if not income_df.empty:
            try:
                # Save income statement to fundamentals table
                records = []
                for _, row in income_df.iterrows():
                    record = {
                        'ticker': row['ticker'],
                        'report_date': row.get('fiscalDateEnding'),
                        'period_type': row['period_type'],
                        'revenue': row.get('totalRevenue', 0),
                        'net_income': row.get('netIncome', 0),
                        'earnings_per_share': row.get('eps', 0),
                        'operating_cash_flow': row.get('operatingCashflow', 0)
                    }
                    records.append(record)
                
                # Use :param syntax for SQLAlchemy 2.0
                query = """
                INSERT INTO fundamentals (ticker, report_date, period_type, revenue, net_income, earnings_per_share, operating_cash_flow)
                VALUES (:ticker, :report_date, :period_type, :revenue, :net_income, :earnings_per_share, :operating_cash_flow)
                ON CONFLICT (ticker, report_date, period_type) DO UPDATE
                SET revenue = EXCLUDED.revenue,
                    net_income = EXCLUDED.net_income,
                    earnings_per_share = EXCLUDED.earnings_per_share,
                    operating_cash_flow = EXCLUDED.operating_cash_flow;
                """
                
                db_manager.execute_many(query, records)
                logger.info(f"Saved {len(records)} fundamental records")
                
            except Exception as e:
                logger.error(f"Failed to save fundamentals", extra={'error': str(e)})
    
    def run_collection(self, ticker: str) -> None:
        """
        Run full data collection for a ticker.
        
        Args:
            ticker: Stock ticker symbol
        """
        logger.info(f"Starting Alpha Vantage collection for {ticker}")
        
        try:
            # Collect company overview
            overview = self.collect_company_overview(ticker)
            
            # Collect income statement
            income_df = self.collect_income_statement(ticker)
            
            # Save to warehouse
            self.save_fundamentals_to_warehouse(overview, income_df)
            
            # Optionally collect and save intraday data
            # intraday_df = self.collect_intraday_data(ticker, '5min')
            # if not intraday_df.empty:
            #     parquet_manager.write_dataframe(intraday_df, ticker, 'intraday', datetime.now())
            
            logger.info(f"Alpha Vantage collection completed for {ticker}")
            
        except Exception as e:
            logger.error(f"Failed to collect data for {ticker}", extra={
                'ticker': ticker,
                'error': str(e)
            })


if __name__ == "__main__":
    # Example usage
    collector = AlphaVantageCollector()
    # Note: This will only work if API key is configured
    # collector.run_collection("AAPL")

