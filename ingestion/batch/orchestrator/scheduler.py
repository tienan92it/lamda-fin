"""
Job scheduler for batch data processing.
Uses APScheduler to orchestrate batch jobs for Binance Spot Crypto data.
"""

from apscheduler.schedulers.blocking import BlockingScheduler
from apscheduler.triggers.cron import CronTrigger
from datetime import datetime
from common.config import settings
from common.logger import setup_logger

# Import job modules
from processing.batch_layer.jobs.daily_aggregation_job import DailyAggregationJob
from processing.batch_layer.jobs.technical_indicators_job import TechnicalIndicatorsJob
from processing.batch_layer.jobs.data_quality_job import DataQualityJob
from processing.batch_layer.jobs.crypto_spot_daily_job import CryptoSpotDailyJob
from processing.batch_layer.transformations.feature_builder import FeatureBuilder

logger = setup_logger(__name__)


class JobScheduler:
    """Manages scheduled batch jobs for Binance Spot Crypto data pipeline."""
    
    def __init__(self):
        """Initialize the scheduler."""
        self.scheduler = BlockingScheduler()
        logger.info("Job scheduler initialized for Binance Spot Crypto")
    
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
    
    def update_crypto_spot_data(self):
        """Job to update crypto spot daily klines from Binance Vision."""
        job = CryptoSpotDailyJob()
        job.run()
    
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
    
    def add_jobs(self):
        """Add all scheduled jobs."""
        
        # Crypto spot data update - every day at 1 AM UTC
        # (Binance Vision data becomes available ~midnight UTC for previous day)
        self.scheduler.add_job(
            func=lambda: self.job_wrapper('crypto_spot_update', self.update_crypto_spot_data),
            trigger=CronTrigger(hour=1, minute=0),
            id='crypto_spot_update',
            name='Update Crypto Spot Data (Binance Vision)',
            replace_existing=True
        )
        
        # Daily aggregation - every day at 2 AM UTC
        self.scheduler.add_job(
            func=lambda: self.job_wrapper('daily_aggregation', self.run_daily_aggregation),
            trigger=CronTrigger(hour=2, minute=0),
            id='daily_aggregation',
            name='Daily Aggregation',
            replace_existing=True
        )
        
        # Technical indicators - every day at 2:30 AM UTC
        self.scheduler.add_job(
            func=lambda: self.job_wrapper('technical_indicators', self.calculate_technical_indicators),
            trigger=CronTrigger(hour=2, minute=30),
            id='technical_indicators',
            name='Calculate Technical Indicators',
            replace_existing=True
        )
        
        # ML features - every day at 3 AM UTC
        self.scheduler.add_job(
            func=lambda: self.job_wrapper('ml_features', self.build_ml_features),
            trigger=CronTrigger(hour=3, minute=0),
            id='ml_features',
            name='Build ML Features',
            replace_existing=True
        )
        
        # Data quality checks - every day at 4 AM UTC
        self.scheduler.add_job(
            func=lambda: self.job_wrapper('data_quality', self.run_data_quality_checks),
            trigger=CronTrigger(hour=4, minute=0),
            id='data_quality',
            name='Data Quality Checks',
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
        
        logger.info("Starting job scheduler for Binance Spot Crypto")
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
