"""
Configuration management using Pydantic settings.
Loads configuration from environment variables with sensible defaults.
Focused on Binance Spot Crypto data pipeline.
"""

from pydantic_settings import BaseSettings
from typing import List


class Settings(BaseSettings):
    """Application settings loaded from environment variables."""
    
    # Environment
    environment: str = "development"
    log_level: str = "INFO"
    
    # PostgreSQL/TimescaleDB
    postgres_host: str = "localhost"
    postgres_port: int = 5432
    postgres_user: str = "postgres"
    postgres_password: str = "postgres"
    postgres_db: str = "trading"
    
    # Kafka Topics
    kafka_bootstrap_servers: str = "localhost:9092"
    kafka_price_topic: str = "price-streaming"
    kafka_spot_trades_topic: str = "spot-trades-stream"
    kafka_spot_orderbook_topic: str = "spot-orderbook-stream"
    kafka_events_topic: str = "market-events"
    
    # MinIO (Data Lake)
    minio_endpoint: str = "localhost:9000"
    minio_access_key: str = "minioadmin"
    minio_secret_key: str = "minioadmin"
    minio_bucket: str = "trading-data-lake"
    minio_secure: bool = False
    
    # Binance Spot Crypto Configuration
    # Top cryptocurrencies by market cap (spot trading pairs)
    crypto_spot_symbols: str = "BTCUSDT,ETHUSDT,XRPUSDT,BNBUSDT,SOLUSDT,TRXUSDT,DOGEUSDT,ADAUSDT,USDTUSD"
    binance_base_url: str = "https://data.binance.vision/data"
    binance_ws_url: str = "wss://stream.binance.com:9443/ws"
    
    # Stream Processing
    stream_window_size_seconds: int = 60
    
    # Batch Processing
    batch_processing_schedule: str = "0 0 * * *"
    
    @property
    def database_url(self) -> str:
        """Get SQLAlchemy database URL."""
        return f"postgresql://{self.postgres_user}:{self.postgres_password}@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
    
    @property
    def crypto_spot_list(self) -> List[str]:
        """Get list of crypto spot symbols from comma-separated string."""
        return [symbol.strip() for symbol in self.crypto_spot_symbols.split(",")]
    
    class Config:
        env_file = ".env"
        case_sensitive = False


# Global settings instance
settings = Settings()

