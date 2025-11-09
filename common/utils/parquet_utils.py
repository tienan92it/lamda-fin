"""
Parquet utility functions for data lake operations.
Handles reading and writing Parquet files to MinIO.
"""

from minio import Minio
from minio.error import S3Error
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from io import BytesIO
from datetime import datetime
from typing import Optional, List, Dict, Any
from common.config import settings
from common.logger import setup_logger

logger = setup_logger(__name__)


class ParquetManager:
    """Manages Parquet file operations with MinIO."""
    
    def __init__(self):
        """Initialize MinIO client."""
        self.client = Minio(
            settings.minio_endpoint,
            access_key=settings.minio_access_key,
            secret_key=settings.minio_secret_key,
            secure=settings.minio_secure
        )
        self.bucket = settings.minio_bucket
        self._ensure_bucket_exists()
        logger.info("Parquet manager initialized", extra={
            'endpoint': settings.minio_endpoint,
            'bucket': self.bucket
        })
    
    def _ensure_bucket_exists(self) -> None:
        """Create bucket if it doesn't exist."""
        try:
            if not self.client.bucket_exists(self.bucket):
                self.client.make_bucket(self.bucket)
                logger.info(f"Created bucket: {self.bucket}")
        except S3Error as e:
            logger.error(f"Error ensuring bucket exists", extra={'error': str(e)})
            raise
    
    def generate_path(
        self,
        ticker: str,
        data_type: str,
        timestamp: Optional[datetime] = None
    ) -> str:
        """
        Generate a partitioned path for Parquet file.
        Format: data_type/year=YYYY/month=MM/day=DD/ticker/data.parquet
        
        Args:
            ticker: Stock ticker symbol
            data_type: Type of data (e.g., 'prices', 'orders', 'fundamentals')
            timestamp: Timestamp for partitioning (defaults to now)
            
        Returns:
            Object path string
        """
        ts = timestamp or datetime.now()
        path = (
            f"{data_type}/"
            f"year={ts.year}/"
            f"month={ts.month:02d}/"
            f"day={ts.day:02d}/"
            f"{ticker}/"
            f"data_{ts.strftime('%Y%m%d_%H%M%S')}.parquet"
        )
        return path
    
    def write_dataframe(
        self,
        df: pd.DataFrame,
        ticker: str,
        data_type: str,
        timestamp: Optional[datetime] = None
    ) -> str:
        """
        Write DataFrame to Parquet file in MinIO.
        
        Args:
            df: Pandas DataFrame to write
            ticker: Stock ticker symbol
            data_type: Type of data
            timestamp: Timestamp for partitioning
            
        Returns:
            Object path where data was written
        """
        if df.empty:
            logger.warning("Attempted to write empty DataFrame")
            return ""
        
        path = self.generate_path(ticker, data_type, timestamp)
        
        try:
            # Convert DataFrame to Parquet in memory
            buffer = BytesIO()
            table = pa.Table.from_pandas(df)
            pq.write_table(table, buffer, compression='snappy')
            buffer.seek(0)
            
            # Upload to MinIO
            self.client.put_object(
                bucket_name=self.bucket,
                object_name=path,
                data=buffer,
                length=buffer.getbuffer().nbytes,
                content_type='application/octet-stream'
            )
            
            logger.info(f"Written Parquet file", extra={
                'path': path,
                'rows': len(df),
                'size_bytes': buffer.getbuffer().nbytes
            })
            return path
            
        except S3Error as e:
            logger.error(f"Failed to write Parquet file", extra={
                'path': path,
                'error': str(e)
            })
            raise
    
    def read_dataframe(self, path: str) -> pd.DataFrame:
        """
        Read Parquet file from MinIO into DataFrame.
        
        Args:
            path: Object path in MinIO
            
        Returns:
            Pandas DataFrame
        """
        try:
            response = self.client.get_object(self.bucket, path)
            data = response.read()
            buffer = BytesIO(data)
            df = pd.read_parquet(buffer)
            
            logger.info(f"Read Parquet file", extra={
                'path': path,
                'rows': len(df)
            })
            return df
            
        except S3Error as e:
            logger.error(f"Failed to read Parquet file", extra={
                'path': path,
                'error': str(e)
            })
            raise
        finally:
            response.close()
            response.release_conn()
    
    def list_files(self, prefix: str) -> List[str]:
        """
        List all Parquet files with a given prefix.
        
        Args:
            prefix: Path prefix to filter by
            
        Returns:
            List of object paths
        """
        try:
            objects = self.client.list_objects(
                self.bucket,
                prefix=prefix,
                recursive=True
            )
            paths = [obj.object_name for obj in objects if obj.object_name.endswith('.parquet')]
            logger.info(f"Listed {len(paths)} Parquet files", extra={'prefix': prefix})
            return paths
            
        except S3Error as e:
            logger.error(f"Failed to list files", extra={
                'prefix': prefix,
                'error': str(e)
            })
            raise
    
    def read_partitioned_data(
        self,
        ticker: str,
        data_type: str,
        start_date: Optional[datetime] = None,
        end_date: Optional[datetime] = None
    ) -> pd.DataFrame:
        """
        Read multiple Parquet files and combine into single DataFrame.
        
        Args:
            ticker: Stock ticker symbol
            data_type: Type of data
            start_date: Start date for filtering
            end_date: End date for filtering
            
        Returns:
            Combined Pandas DataFrame
        """
        prefix = f"{data_type}/"
        files = self.list_files(prefix)
        
        # Filter files by ticker and date range
        filtered_files = []
        for file in files:
            if f"/{ticker}/" in file:
                # Extract date from path (year=YYYY/month=MM/day=DD)
                try:
                    parts = file.split('/')
                    year = int(parts[1].split('=')[1])
                    month = int(parts[2].split('=')[1])
                    day = int(parts[3].split('=')[1])
                    file_date = datetime(year, month, day)
                    
                    if start_date and file_date < start_date:
                        continue
                    if end_date and file_date > end_date:
                        continue
                    
                    filtered_files.append(file)
                except (IndexError, ValueError):
                    continue
        
        if not filtered_files:
            logger.warning(f"No files found", extra={
                'ticker': ticker,
                'data_type': data_type
            })
            return pd.DataFrame()
        
        # Read and combine all files
        dfs = []
        for file in filtered_files:
            try:
                df = self.read_dataframe(file)
                dfs.append(df)
            except Exception as e:
                logger.error(f"Failed to read file", extra={
                    'file': file,
                    'error': str(e)
                })
        
        if not dfs:
            return pd.DataFrame()
        
        combined_df = pd.concat(dfs, ignore_index=True)
        logger.info(f"Combined {len(dfs)} files into DataFrame", extra={
            'ticker': ticker,
            'data_type': data_type,
            'total_rows': len(combined_df)
        })
        
        return combined_df


# Global parquet manager instance
parquet_manager = ParquetManager()

