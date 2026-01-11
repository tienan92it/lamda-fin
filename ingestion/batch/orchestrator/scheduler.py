"""
Job scheduler for batch data processing.
Uses APScheduler to orchestrate batch jobs for Binance Spot Crypto data.

Supports two pipeline modes:
1. Legacy mode: Direct ingestion to warehouse
2. Medallion mode: Bronze -> Silver -> Gold layer transformations
"""

from apscheduler.schedulers.blocking import BlockingScheduler
from apscheduler.triggers.cron import CronTrigger
from datetime import datetime
from typing import Dict, Any
from common.config import settings
from common.logger import setup_logger

# Import legacy job modules
from processing.batch_layer.jobs.daily_aggregation_job import DailyAggregationJob
from processing.batch_layer.jobs.technical_indicators_job import TechnicalIndicatorsJob
from processing.batch_layer.jobs.data_quality_job import DataQualityJob
from processing.batch_layer.jobs.crypto_spot_daily_job import CryptoSpotDailyJob
from processing.batch_layer.transformations.feature_builder import FeatureBuilder

# Import medallion job modules
from processing.batch_layer.jobs.bronze_to_silver_job import BronzeToSilverJob
from processing.batch_layer.jobs.silver_to_gold_job import SilverToGoldJob

logger = setup_logger(__name__)


class JobScheduler:
    """Manages scheduled batch jobs for Binance Spot Crypto data pipeline."""
    
    def __init__(self, use_medallion: bool = True):
        """
        Initialize the scheduler.
        
        Args:
            use_medallion: If True, use Medallion Architecture pipeline.
                          If False, use legacy direct-to-warehouse pipeline.
        """
        self.scheduler = BlockingScheduler()
        self.use_medallion = use_medallion
        self.pipeline_results: Dict[str, Any] = {}
        
        mode = "Medallion Architecture" if use_medallion else "Legacy"
        logger.info(f"Job scheduler initialized ({mode} mode)")
    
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
            
            result = job_func()
            
            duration = (datetime.now() - start_time).total_seconds()
            self.pipeline_results[job_name] = {
                'status': 'success',
                'duration_seconds': duration,
                'result': result,
                'completed_at': datetime.now().isoformat()
            }
            
            logger.info(f"Completed job: {job_name}", extra={
                'job': job_name,
                'duration_seconds': duration
            })
            
            return result
            
        except Exception as e:
            self.pipeline_results[job_name] = {
                'status': 'failed',
                'error': str(e),
                'completed_at': datetime.now().isoformat()
            }
            logger.error(f"Job failed: {job_name}", extra={
                'job': job_name,
                'error': str(e)
            })
            return None
    
    # ==================== MEDALLION PIPELINE JOBS ====================
    
    def ingest_to_bronze(self):
        """
        Job to ingest raw data to Bronze layer.
        Collects data from Binance Vision and stores in Bronze layer.
        """
        job = CryptoSpotDailyJob()
        return job.run()
    
    def transform_bronze_to_silver(self):
        """
        Job to transform Bronze data to Silver layer.
        Validates, cleans, and deduplicates raw data.
        """
        job = BronzeToSilverJob()
        return job.run(
            tickers=None,  # Process all available tickers
            data_type="spot/klines/1d",
            source="binance",
            save_to_warehouse=True
        )
    
    def transform_silver_to_gold(self):
        """
        Job to transform Silver data to Gold layer.
        Calculates technical indicators and ML features.
        """
        job = SilverToGoldJob()
        return job.run(
            tickers=None,  # Process all available tickers
            source="binance",
            lookback_days=250,
            save_to_warehouse=True
        )
    
    def run_medallion_pipeline(self):
        """
        Run the full Medallion pipeline: Bronze -> Silver -> Gold.
        This is a sequential pipeline ensuring data flows correctly between layers.
        """
        logger.info("Starting full Medallion pipeline")
        start_time = datetime.now()
        
        pipeline_steps = [
            ('bronze_ingest', self.ingest_to_bronze),
            ('bronze_to_silver', self.transform_bronze_to_silver),
            ('silver_to_gold', self.transform_silver_to_gold),
            ('data_quality', self.run_data_quality_checks)
        ]
        
        results = {
            'pipeline': 'medallion',
            'started_at': start_time.isoformat(),
            'steps': {}
        }
        
        for step_name, step_func in pipeline_steps:
            step_result = self.job_wrapper(step_name, step_func)
            results['steps'][step_name] = self.pipeline_results.get(step_name, {})
            
            # Stop pipeline if a critical step fails
            if step_result is None and step_name in ['bronze_ingest', 'bronze_to_silver']:
                logger.error(f"Pipeline stopped due to failure in {step_name}")
                results['status'] = 'failed'
                results['failed_at'] = step_name
                break
        else:
            results['status'] = 'success'
        
        results['completed_at'] = datetime.now().isoformat()
        results['duration_seconds'] = (datetime.now() - start_time).total_seconds()
        
        logger.info("Medallion pipeline completed", extra={
            'status': results['status'],
            'duration_seconds': results['duration_seconds']
        })
        
        return results
    
    # ==================== LEGACY PIPELINE JOBS ====================
    
    def update_crypto_spot_data(self):
        """Job to update crypto spot daily klines from Binance Vision."""
        job = CryptoSpotDailyJob()
        return job.run()
    
    def run_daily_aggregation(self):
        """Job to aggregate price data into daily candles."""
        job = DailyAggregationJob()
        return job.run()
    
    def calculate_technical_indicators(self):
        """Job to calculate technical indicators."""
        job = TechnicalIndicatorsJob()
        return job.run()
    
    def build_ml_features(self):
        """Job to build ML features."""
        builder = FeatureBuilder()
        return builder.run()
    
    def run_data_quality_checks(self):
        """Job to run data quality checks."""
        job = DataQualityJob()
        return job.run()
    
    # ==================== SCHEDULER MANAGEMENT ====================
    
    def add_medallion_jobs(self):
        """Add Medallion Architecture pipeline jobs."""
        
        # Full Medallion pipeline - every day at 1 AM UTC
        # Runs Bronze -> Silver -> Gold -> Quality checks
        self.scheduler.add_job(
            func=lambda: self.job_wrapper('medallion_pipeline', self.run_medallion_pipeline),
            trigger=CronTrigger(hour=1, minute=0),
            id='medallion_pipeline',
            name='Medallion Pipeline (Bronze→Silver→Gold)',
            replace_existing=True
        )
        
        # Individual layer jobs can also be scheduled separately if needed
        
        # Bronze layer ingestion - every day at 1 AM UTC
        self.scheduler.add_job(
            func=lambda: self.job_wrapper('bronze_ingest', self.ingest_to_bronze),
            trigger=CronTrigger(hour=1, minute=0),
            id='bronze_ingest',
            name='Bronze Layer Ingestion',
            replace_existing=True
        )
        
        # Bronze to Silver - every day at 2 AM UTC
        self.scheduler.add_job(
            func=lambda: self.job_wrapper('bronze_to_silver', self.transform_bronze_to_silver),
            trigger=CronTrigger(hour=2, minute=0),
            id='bronze_to_silver',
            name='Bronze → Silver Transformation',
            replace_existing=True
        )
        
        # Silver to Gold - every day at 3 AM UTC
        self.scheduler.add_job(
            func=lambda: self.job_wrapper('silver_to_gold', self.transform_silver_to_gold),
            trigger=CronTrigger(hour=3, minute=0),
            id='silver_to_gold',
            name='Silver → Gold Transformation',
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
        
        logger.info("Medallion Architecture jobs scheduled", extra={
            'job_count': len(self.scheduler.get_jobs())
        })
    
    def add_legacy_jobs(self):
        """Add legacy pipeline jobs (direct to warehouse)."""
        
        # Crypto spot data update - every day at 1 AM UTC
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
        
        logger.info("Legacy jobs scheduled", extra={
            'job_count': len(self.scheduler.get_jobs())
        })
    
    def add_jobs(self):
        """Add all scheduled jobs based on pipeline mode."""
        if self.use_medallion:
            self.add_medallion_jobs()
        else:
            self.add_legacy_jobs()
    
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
        
        mode = "Medallion Architecture" if self.use_medallion else "Legacy"
        logger.info(f"Starting job scheduler ({mode} mode)")
        
        try:
            self.scheduler.start()
        except (KeyboardInterrupt, SystemExit):
            logger.info("Scheduler stopped by user")
        except Exception as e:
            logger.error(f"Scheduler error", extra={'error': str(e)})
            raise
    
    def run_once(self, job_name: str = 'medallion_pipeline'):
        """
        Run a specific job once immediately (useful for testing).
        
        Args:
            job_name: Name of job to run
        """
        job_map = {
            'medallion_pipeline': self.run_medallion_pipeline,
            'bronze_ingest': self.ingest_to_bronze,
            'bronze_to_silver': self.transform_bronze_to_silver,
            'silver_to_gold': self.transform_silver_to_gold,
            'data_quality': self.run_data_quality_checks,
            # Legacy jobs
            'crypto_spot_update': self.update_crypto_spot_data,
            'daily_aggregation': self.run_daily_aggregation,
            'technical_indicators': self.calculate_technical_indicators,
            'ml_features': self.build_ml_features
        }
        
        if job_name not in job_map:
            logger.error(f"Unknown job: {job_name}")
            return None
        
        return self.job_wrapper(job_name, job_map[job_name])


def main():
    """Main entry point for the scheduler."""
    import sys
    
    # Parse command line arguments
    use_medallion = True
    run_once = None
    
    for arg in sys.argv[1:]:
        if arg == '--legacy':
            use_medallion = False
        elif arg.startswith('--run='):
            run_once = arg.split('=')[1]
    
    scheduler = JobScheduler(use_medallion=use_medallion)
    
    if run_once:
        # Run a specific job once
        result = scheduler.run_once(run_once)
        print(f"Job result: {result}")
    else:
        # Start the scheduler
        scheduler.start()


if __name__ == "__main__":
    main()
