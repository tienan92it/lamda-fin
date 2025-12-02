"""
Job scheduler for batch data processing.
Uses APScheduler to orchestrate batch jobs.
"""

from apscheduler.schedulers.blocking import BlockingScheduler
from apscheduler.triggers.cron import CronTrigger
from datetime import datetime
from common.config import settings
from common.logger import setup_logger

# Import job modules
from ingestion.batch.collectors.historical_data_collector import HistoricalDataCollector
from ingestion.batch.collectors.market_data_collector import AlphaVantageCollector
from processing.batch_layer.jobs.daily_aggregation_job import DailyAggregationJob
from processing.batch_layer.jobs.technical_indicators_job import TechnicalIndicatorsJob
from processing.batch_layer.jobs.data_quality_job import DataQualityJob
from processing.batch_layer.jobs.crypto_spot_daily_job import CryptoSpotDailyJob
from processing.batch_layer.transformations.feature_builder import FeatureBuilder

logger = setup_logger(__name__)


class JobScheduler:
    """Manages scheduled batch jobs."""
    
    def __init__(self):
        """Initialize the scheduler."""
        self.scheduler = BlockingScheduler()
        self.tickers = settings.ticker_list
        logger.info("Job scheduler initialized")
    
    def job_wrapper(self, job_name: str, job_func):
        """
        Wrapper for job execution with logging.
        
        Args:
            job_name: Name of the job
            job_func: Function to execute
        """
        try:
            logger.info(f"Starting job: {job_name}")
            start_time = datetime.now()
            
            job_func()
            
            duration = (datetime.now() - start_time).total_seconds()
            logger.info(f"Completed job: {job_name}", extra={
                'job': job_name,
                'duration_seconds': duration
            })
            
        except Exception as e:
            logger.error(f"Job failed: {job_name}", extra={
                'job': job_name,
                'error': str(e)
            })
    
    def collect_historical_data(self):
        """Job to collect historical data from Yahoo Finance."""
        collector = HistoricalDataCollector()
        collector.run_collection()
    
    def collect_market_data(self):
        """Job to collect market data from Alpha Vantage."""
        if not settings.alpha_vantage_api_key or settings.alpha_vantage_api_key == "T7XXGRQPJJXNNM8O":
            logger.warning("Alpha Vantage API key not configured, skipping market data collection")
            return
        
        collector = AlphaVantageCollector()
        for ticker in self.tickers:
            try:
                collector.run_collection(ticker)
            except Exception as e:
                logger.error(f"Failed to collect market data for {ticker}", extra={
                    'ticker': ticker,
                    'error': str(e)
                })
    
    def run_daily_aggregation(self):
        """Job to aggregate price data into daily candles."""
        job = DailyAggregationJob()
        job.run()
    
    def calculate_technical_indicators(self):
        """Job to calculate technical indicators."""
        job = TechnicalIndicatorsJob()
        job.run()
    
    def build_ml_features(self):
        """Job to build ML features."""
        builder = FeatureBuilder()
        builder.run()
    
    def run_data_quality_checks(self):
        """Job to run data quality checks."""
        job = DataQualityJob()
        job.run()
    
    def update_crypto_spot_data(self):
        """Job to update crypto spot daily klines."""
        job = CryptoSpotDailyJob()
        job.run()
    
    def add_jobs(self):
        """Add all scheduled jobs."""
        
        # Historical data collection - every day at 6 PM (after market close)
        self.scheduler.add_job(
            func=lambda: self.job_wrapper('collect_historical_data', self.collect_historical_data),
            trigger=CronTrigger(hour=18, minute=0),
            id='collect_historical_data',
            name='Collect Historical Data',
            replace_existing=True
        )
        
        # Market data collection - every day at 7 PM
        self.scheduler.add_job(
            func=lambda: self.job_wrapper('collect_market_data', self.collect_market_data),
            trigger=CronTrigger(hour=19, minute=0),
            id='collect_market_data',
            name='Collect Market Data (Alpha Vantage)',
            replace_existing=True
        )
        
        # Daily aggregation - every day at 8 PM
        self.scheduler.add_job(
            func=lambda: self.job_wrapper('daily_aggregation', self.run_daily_aggregation),
            trigger=CronTrigger(hour=20, minute=0),
            id='daily_aggregation',
            name='Daily Aggregation',
            replace_existing=True
        )
        
        # Technical indicators - every day at 8:30 PM
        self.scheduler.add_job(
            func=lambda: self.job_wrapper('technical_indicators', self.calculate_technical_indicators),
            trigger=CronTrigger(hour=20, minute=30),
            id='technical_indicators',
            name='Calculate Technical Indicators',
            replace_existing=True
        )
        
        # ML features - every day at 9 PM
        self.scheduler.add_job(
            func=lambda: self.job_wrapper('ml_features', self.build_ml_features),
            trigger=CronTrigger(hour=21, minute=0),
            id='ml_features',
            name='Build ML Features',
            replace_existing=True
        )
        
        # Data quality checks - every day at 10 PM
        self.scheduler.add_job(
            func=lambda: self.job_wrapper('data_quality', self.run_data_quality_checks),
            trigger=CronTrigger(hour=22, minute=0),
            id='data_quality',
            name='Data Quality Checks',
            replace_existing=True
        )
        
        # Crypto spot data update - every day at 1 AM UTC (Binance data available ~midnight UTC)
        self.scheduler.add_job(
            func=lambda: self.job_wrapper('crypto_spot_update', self.update_crypto_spot_data),
            trigger=CronTrigger(hour=1, minute=0),
            id='crypto_spot_update',
            name='Update Crypto Spot Data',
            replace_existing=True
        )
        
        logger.info("All jobs scheduled", extra={
            'job_count': len(self.scheduler.get_jobs())
        })
    
    def print_jobs(self):
        """Print all scheduled jobs."""
        logger.info("Scheduled jobs:")
        for job in self.scheduler.get_jobs():
            logger.info(f"  - {job.name} (ID: {job.id})", extra={
                'job_id': job.id,
                'job_name': job.name,
                'next_run': job.next_run_time
            })
    
    def start(self):
        """Start the scheduler."""
        self.add_jobs()
        self.print_jobs()
        
        logger.info("Starting job scheduler")
        try:
            self.scheduler.start()
        except (KeyboardInterrupt, SystemExit):
            logger.info("Scheduler stopped by user")
        except Exception as e:
            logger.error(f"Scheduler error", extra={'error': str(e)})
            raise


def main():
    """Main entry point for the scheduler."""
    scheduler = JobScheduler()
    scheduler.start()


if __name__ == "__main__":
    main()

