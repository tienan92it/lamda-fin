"""
Binance Vision Spot data collector for cryptocurrency spot data.
Downloads historical kline (candlestick) data from Binance public data repository.
Source: https://data.binance.vision/

Uses Medallion Architecture:
- Raw data is written to Bronze layer (MinIO)
- Also saved to warehouse for backward compatibility
"""

import requests
import pandas as pd
from datetime import datetime, timedelta, date
from typing import Optional, List, Dict, Any
import zipfile
import io
import time
from common.config import settings
from common.logger import setup_logger
from common.utils.parquet_utils import parquet_manager
from common.utils.db_utils import db_manager
from common.medallion.layer_manager import MedallionLayer, medallion_manager

logger = setup_logger(__name__)


class BinanceSpotCollector:
    """Collects historical cryptocurrency spot data from Binance Vision."""
    
    def __init__(self):
        """Initialize the Binance spot collector."""
        self.base_url = "https://data.binance.vision/data"
        self.market_type = "spot"  # Spot market
        self.data_type = "daily/klines"
        logger.info("Binance spot data collector initialized")
    
    def download_daily_klines(
        self,
        symbol: str,
        interval: str,
        date: datetime
    ) -> Optional[pd.DataFrame]:
        """
        Download and extract daily kline data for a symbol.
        
        Args:
            symbol: Trading pair symbol (e.g., 'BTCUSDT')
            interval: Kline interval ('1m', '5m', '1h', '1d', etc.)
            date: Date to download
            
        Returns:
            DataFrame with kline data or None if failed
        """
        date_str = date.strftime('%Y-%m-%d')
        filename = f"{symbol}-{interval}-{date_str}.zip"
        
        # Construct URL
        url = f"{self.base_url}/{self.market_type}/{self.data_type}/{symbol}/{interval}/{filename}"
        
        logger.info(f"Downloading {symbol} spot klines for {date_str}", extra={
            'symbol': symbol,
            'interval': interval,
            'date': date_str,
            'url': url
        })
        
        try:
            # Download the zip file
            response = requests.get(url, timeout=60)
            response.raise_for_status()
            
            # Extract CSV from zip
            with zipfile.ZipFile(io.BytesIO(response.content)) as zip_file:
                # Get the CSV filename (should be the same as zip but with .csv)
                csv_filename = filename.replace('.zip', '.csv')
                
                # Read CSV data (Binance CSV files are headerless)
                # Format: open_time, open, high, low, close, volume, close_time, 
                #        quote_asset_volume, number_of_trades, taker_buy_base_asset_volume, 
                #        taker_buy_quote_asset_volume, ignore
                column_names = [
                    'open_time', 'open', 'high', 'low', 'close', 'volume',
                    'close_time', 'quote_asset_volume', 'number_of_trades',
                    'taker_buy_base_asset_volume', 'taker_buy_quote_asset_volume', 'ignore'
                ]
                
                with zip_file.open(csv_filename) as csv_file:
                    df = pd.read_csv(csv_file, header=None, names=column_names)
                    
                    # Convert timestamps to datetime
                    # Binance spot data uses microseconds (16 digits) for timestamps
                    # Check if timestamp is in microseconds (>= 1e15) or milliseconds (< 1e15)
                    first_ts = df['open_time'].iloc[0] if len(df) > 0 else 0
                    if first_ts >= 1e15:
                        # Microseconds
                        df['open_time'] = pd.to_datetime(df['open_time'], unit='us', errors='coerce')
                        df['close_time'] = pd.to_datetime(df['close_time'], unit='us', errors='coerce')
                    else:
                        # Milliseconds
                        df['open_time'] = pd.to_datetime(df['open_time'], unit='ms', errors='coerce')
                        df['close_time'] = pd.to_datetime(df['close_time'], unit='ms', errors='coerce')
                    
                    # Add symbol and interval
                    df['symbol'] = symbol
                    df['interval'] = interval
                    
                    # Convert numeric columns
                    numeric_cols = ['open', 'high', 'low', 'close', 'volume', 
                                   'quote_asset_volume', 'taker_buy_base_asset_volume', 
                                   'taker_buy_quote_asset_volume']
                    for col in numeric_cols:
                        df[col] = pd.to_numeric(df[col], errors='coerce')
                    
                    df['number_of_trades'] = df['number_of_trades'].astype(int)
                    
                    logger.info(f"Downloaded {len(df)} spot klines for {symbol} on {date_str}")
                    return df
                    
        except requests.exceptions.HTTPError as e:
            if e.response.status_code == 404:
                logger.warning(f"No spot data available for {symbol} on {date_str}")
            else:
                logger.error(f"HTTP error downloading spot {symbol}", extra={
                    'symbol': symbol,
                    'date': date_str,
                    'status_code': e.response.status_code,
                    'error': str(e)
                })
            return None
            
        except Exception as e:
            logger.error(f"Failed to download spot {symbol} klines", extra={
                'symbol': symbol,
                'date': date_str,
                'error': str(e)
            })
            return None
    
    def transform_klines_to_candles(
        self,
        df: pd.DataFrame,
        interval: str
    ) -> pd.DataFrame:
        """
        Transform kline data to match our daily_candles schema.
        
        Args:
            df: DataFrame with kline data
            interval: Time interval
            
        Returns:
            Transformed DataFrame
        """
        if df.empty:
            return pd.DataFrame()
        
        # Ensure open_time is datetime (already converted in download_daily_klines)
        # Filter out any rows with invalid timestamps
        df = df[df['open_time'].notna()].copy()
        
        if df.empty:
            return pd.DataFrame()
        
        # For daily interval, use date; for intraday, use timestamp
        if interval == '1d':
            df['date'] = df['open_time'].dt.date
            df['timestamp'] = df['open_time']
        else:
            df['timestamp'] = df['open_time']
            df['date'] = df['open_time'].dt.date
        
        # Rename to match schema
        df.rename(columns={
            'symbol': 'ticker',
            'volume': 'volume'
        }, inplace=True)
        
        # Add adjusted_close (same as close for crypto)
        df['adjusted_close'] = df['close']
        df['dividend'] = 0  # No dividends in crypto
        df['split_coefficient'] = 1  # No splits in crypto
        
        # Extract buy/sell volume from Binance data
        df['buy_volume'] = df['taker_buy_base_asset_volume'].fillna(0).astype(int)
        df['sell_volume'] = (df['volume'] - df['taker_buy_base_asset_volume']).fillna(0).astype(int)
        df['volume_delta'] = df['buy_volume'] - df['sell_volume']
        df['trade_count'] = df['number_of_trades'].fillna(0).astype(int)
        
        return df
    
    def save_to_data_lake(
        self,
        df: pd.DataFrame,
        symbol: str,
        data_type: str = "crypto_spot_klines"
    ) -> None:
        """
        Save kline data to data lake (Bronze layer - Medallion Architecture).
        
        Args:
            df: DataFrame with kline data
            symbol: Trading pair symbol
            data_type: Type of data
        """
        if df.empty:
            return
        
        try:
            # Write to Bronze layer using Medallion architecture
            path = medallion_manager.write_dataframe(
                df=df,
                layer=MedallionLayer.BRONZE,
                source="binance",
                data_type=f"spot/{data_type}",
                ticker=symbol,
                timestamp=datetime.now(),
                metadata={
                    'market_type': self.market_type,
                    'data_source': 'binance_vision'
                }
            )
            logger.info(f"Saved crypto spot data to Bronze layer", extra={
                'symbol': symbol,
                'data_type': data_type,
                'path': path,
                'rows': len(df),
                'layer': 'bronze'
            })
        except Exception as e:
            logger.error(f"Failed to save spot data to Bronze layer", extra={
                'symbol': symbol,
                'error': str(e)
            })
    
    def save_daily_to_warehouse(self, df: pd.DataFrame) -> None:
        """
        Save daily kline data to warehouse.
        
        Args:
            df: DataFrame with daily kline data
        """
        if df.empty:
            return
        
        try:
            # First ensure the symbol exists in tickers table
            symbols = df['ticker'].unique()
            for symbol in symbols:
                ticker_record = {
                    'ticker': symbol,
                    'name': f"{symbol} Spot",
                    'asset_type': 'crypto',
                    'sector': 'Cryptocurrency',
                    'industry': 'Crypto Spot',
                    'market_cap': 0,
                    'country': 'Global',
                    'exchange': 'Binance'
                }
                
                query = """
                INSERT INTO tickers (ticker, name, asset_type, sector, industry, market_cap, country, exchange, updated_at)
                VALUES (:ticker, :name, :asset_type, :sector, :industry, :market_cap, :country, :exchange, NOW())
                ON CONFLICT (ticker) DO UPDATE
                SET name = EXCLUDED.name,
                    asset_type = EXCLUDED.asset_type,
                    sector = EXCLUDED.sector,
                    industry = EXCLUDED.industry,
                    exchange = EXCLUDED.exchange,
                    updated_at = NOW();
                """
                db_manager.execute_many(query, [ticker_record])
            
            # Prepare records for daily_candles with buy/sell volume
            records = []
            for _, row in df.iterrows():
                # Convert date to Python date object, skip if NaT
                date_value = row['date']
                if pd.isna(date_value):
                    logger.warning(f"Skipping row with invalid date: {row.get('ticker', 'unknown')}")
                    continue
                
                # Ensure date is a Python date object
                if isinstance(date_value, pd.Timestamp):
                    date_value = date_value.date()
                elif isinstance(date_value, datetime):
                    date_value = date_value.date()
                elif not isinstance(date_value, date):
                    date_value = pd.to_datetime(date_value).date()
                
                record = {
                    'date': date_value,
                    'ticker': row['ticker'],
                    'open': float(row['open']),
                    'high': float(row['high']),
                    'low': float(row['low']),
                    'close': float(row['close']),
                    'adjusted_close': float(row['adjusted_close']),
                    'volume': int(row['volume']),
                    'dividend': 0,
                    'split_coefficient': 1,
                    'buy_volume': int(row['buy_volume']),
                    'sell_volume': int(row['sell_volume']),
                    'volume_delta': int(row['volume_delta']),
                    'trade_count': int(row['trade_count'])
                }
                records.append(record)
            
            query = """
            INSERT INTO daily_candles (date, ticker, open, high, low, close, adjusted_close, volume, 
                                       dividend, split_coefficient, buy_volume, sell_volume, volume_delta, trade_count)
            VALUES (:date, :ticker, :open, :high, :low, :close, :adjusted_close, :volume, 
                    :dividend, :split_coefficient, :buy_volume, :sell_volume, :volume_delta, :trade_count)
            ON CONFLICT (date, ticker) DO UPDATE
            SET open = EXCLUDED.open,
                high = EXCLUDED.high,
                low = EXCLUDED.low,
                close = EXCLUDED.close,
                adjusted_close = EXCLUDED.adjusted_close,
                volume = EXCLUDED.volume,
                buy_volume = EXCLUDED.buy_volume,
                sell_volume = EXCLUDED.sell_volume,
                volume_delta = EXCLUDED.volume_delta,
                trade_count = EXCLUDED.trade_count;
            """
            
            db_manager.execute_many(query, records)
            logger.info(f"Saved {len(records)} crypto spot daily candles to warehouse")
            
        except Exception as e:
            logger.error(f"Failed to save spot data to warehouse", extra={
                'error': str(e),
                'records': len(df)
            })
    
    def save_intraday_to_timescaledb(self, df: pd.DataFrame) -> None:
        """
        Save intraday kline data to TimescaleDB for real-time queries.
        
        Args:
            df: DataFrame with intraday kline data
        """
        if df.empty:
            return
        
        try:
            records = []
            for _, row in df.iterrows():
                record = {
                    'timestamp': row['timestamp'],
                    'ticker': row['ticker'],
                    'open': float(row['open']),
                    'high': float(row['high']),
                    'low': float(row['low']),
                    'close': float(row['close']),
                    'volume': int(row['volume'])
                }
                records.append(record)
            
            db_manager.insert_prices_batch(records)
            logger.info(f"Saved {len(records)} crypto spot intraday ticks to TimescaleDB")
            
        except Exception as e:
            logger.error(f"Failed to save spot intraday data", extra={
                'error': str(e),
                'records': len(df)
            })
    
    def collect_date_range(
        self,
        symbol: str,
        interval: str,
        start_date: datetime,
        end_date: datetime,
        delay_seconds: float = 0.1
    ) -> None:
        """
        Collect kline data for a date range.
        
        Args:
            symbol: Trading pair symbol
            interval: Kline interval
            start_date: Start date
            end_date: End date
            delay_seconds: Delay between requests (be nice to Binance servers)
        """
        logger.info(f"Starting Binance spot collection for {symbol}", extra={
            'symbol': symbol,
            'interval': interval,
            'start_date': start_date.date(),
            'end_date': end_date.date()
        })
        
        current_date = start_date
        successful = 0
        failed = 0
        
        while current_date <= end_date:
            try:
                df = self.download_daily_klines(symbol, interval, current_date)
                
                if df is not None and not df.empty:
                    # Transform data
                    df = self.transform_klines_to_candles(df, interval)
                    
                    # Save raw data to Bronze layer (Medallion Architecture)
                    self.save_to_data_lake(df, symbol, f"klines/{interval}")
                    
                    # Save to appropriate storage based on interval (backward compatibility)
                    if interval == '1d':
                        self.save_daily_to_warehouse(df)
                    else:
                        # For intraday data, save to TimescaleDB
                        self.save_intraday_to_timescaledb(df)
                    
                    successful += 1
                else:
                    failed += 1
                
                # Be nice to Binance servers
                time.sleep(delay_seconds)
                
            except Exception as e:
                failed += 1
                logger.error(f"Failed to process {current_date}", extra={
                    'symbol': symbol,
                    'date': current_date.date(),
                    'error': str(e)
                })
            
            current_date += timedelta(days=1)
        
        logger.info(f"Binance spot collection completed for {symbol}", extra={
            'symbol': symbol,
            'interval': interval,
            'successful': successful,
            'failed': failed,
            'total_days': (end_date - start_date).days + 1
        })
    
    def collect_recent_data(
        self,
        symbol: str = "BTCUSDT",
        interval: str = "1d",
        days: int = 30
    ) -> None:
        """
        Collect recent data for a symbol.
        
        Args:
            symbol: Trading pair symbol
            interval: Kline interval
            days: Number of days to collect
        """
        end_date = datetime.now()
        start_date = end_date - timedelta(days=days)
        
        self.collect_date_range(symbol, interval, start_date, end_date)


if __name__ == "__main__":
    import sys
    
    # Default: collect last 30 days of BTCUSDT daily data
    collector = BinanceSpotCollector()
    
    symbol = sys.argv[1] if len(sys.argv) > 1 else "BTCUSDT"
    interval = sys.argv[2] if len(sys.argv) > 2 else "1d"
    days = int(sys.argv[3]) if len(sys.argv) > 3 else 30
    
    logger.info(f"Collecting Binance spot data: {symbol} {interval} for last {days} days")
    collector.collect_recent_data(symbol, interval, days)

