"""
Data quality job for monitoring data integrity.
Performs various data quality checks on the warehouse.
"""

import pandas as pd
from datetime import datetime, timedelta
from typing import List, Dict, Any
from common.config import settings
from common.logger import setup_logger
from common.utils.db_utils import db_manager

logger = setup_logger(__name__)


class DataQualityJob:
    """Performs data quality checks on warehouse data."""
    
    def __init__(self):
        """Initialize the data quality job."""
        logger.info("Data quality job initialized")
    
    def check_missing_data(self, table_name: str, date_column: str = 'date') -> Dict[str, Any]:
        """
        Check for missing data in a table.
        
        Args:
            table_name: Name of the table to check
            date_column: Name of the date column
            
        Returns:
            Check results dictionary
        """
        query = f"""
        SELECT 
            COUNT(*) as total_rows,
            COUNT(DISTINCT {date_column}) as unique_dates,
            COUNT(DISTINCT ticker) as unique_tickers,
            MIN({date_column}) as min_date,
            MAX({date_column}) as max_date
        FROM {table_name};
        """
        
        try:
            results = db_manager.execute_query(query)
            if results:
                result = results[0]
                return {
                    'check': 'missing_data',
                    'table': table_name,
                    'total_rows': result['total_rows'],
                    'unique_dates': result['unique_dates'],
                    'unique_tickers': result['unique_tickers'],
                    'date_range': f"{result['min_date']} to {result['max_date']}",
                    'status': 'pass' if result['total_rows'] > 0 else 'fail'
                }
        except Exception as e:
            logger.error(f"Failed missing data check", extra={
                'table': table_name,
                'error': str(e)
            })
        
        return {
            'check': 'missing_data',
            'table': table_name,
            'status': 'error'
        }
    
    def check_null_values(self, table_name: str, critical_columns: List[str]) -> Dict[str, Any]:
        """
        Check for null values in critical columns.
        
        Args:
            table_name: Name of the table to check
            critical_columns: List of columns that shouldn't have nulls
            
        Returns:
            Check results dictionary
        """
        null_counts = {}
        
        for column in critical_columns:
            query = f"""
            SELECT COUNT(*) as null_count
            FROM {table_name}
            WHERE {column} IS NULL;
            """
            
            try:
                results = db_manager.execute_query(query)
                if results:
                    null_counts[column] = results[0]['null_count']
            except Exception as e:
                logger.error(f"Failed null check for {column}", extra={
                    'table': table_name,
                    'column': column,
                    'error': str(e)
                })
                null_counts[column] = -1
        
        total_nulls = sum(v for v in null_counts.values() if v >= 0)
        
        return {
            'check': 'null_values',
            'table': table_name,
            'null_counts': null_counts,
            'total_nulls': total_nulls,
            'status': 'pass' if total_nulls == 0 else 'warning'
        }
    
    def check_data_freshness(self, table_name: str, max_age_hours: int = 24) -> Dict[str, Any]:
        """
        Check if data is fresh (recently updated).
        
        Args:
            table_name: Name of the table to check
            max_age_hours: Maximum acceptable age in hours
            
        Returns:
            Check results dictionary
        """
        query = f"""
        SELECT MAX(date) as latest_date
        FROM {table_name};
        """
        
        try:
            results = db_manager.execute_query(query)
            if results and results[0]['latest_date']:
                latest_date = pd.to_datetime(results[0]['latest_date'])
                age_hours = (datetime.now() - latest_date).total_seconds() / 3600
                
                return {
                    'check': 'data_freshness',
                    'table': table_name,
                    'latest_date': latest_date.isoformat(),
                    'age_hours': age_hours,
                    'max_age_hours': max_age_hours,
                    'status': 'pass' if age_hours <= max_age_hours else 'warning'
                }
        except Exception as e:
            logger.error(f"Failed freshness check", extra={
                'table': table_name,
                'error': str(e)
            })
        
        return {
            'check': 'data_freshness',
            'table': table_name,
            'status': 'error'
        }
    
    def check_price_anomalies(self) -> Dict[str, Any]:
        """
        Check for price anomalies (negative prices, extreme changes).
        
        Returns:
            Check results dictionary
        """
        query = """
        SELECT 
            ticker,
            date,
            close,
            LAG(close) OVER (PARTITION BY ticker ORDER BY date) as prev_close
        FROM daily_candles
        WHERE date >= CURRENT_DATE - INTERVAL '7 days'
        ORDER BY ticker, date;
        """
        
        try:
            results = db_manager.execute_query(query)
            if not results:
                return {
                    'check': 'price_anomalies',
                    'status': 'pass',
                    'anomalies': []
                }
            
            df = pd.DataFrame(results)
            anomalies = []
            
            # Check for negative prices
            negative_prices = df[df['close'] < 0]
            if not negative_prices.empty:
                anomalies.append({
                    'type': 'negative_price',
                    'count': len(negative_prices),
                    'examples': negative_prices.head(5).to_dict('records')
                })
            
            # Check for extreme changes (>50% in one day)
            df['pct_change'] = ((df['close'] - df['prev_close']) / df['prev_close']) * 100
            extreme_changes = df[df['pct_change'].abs() > 50]
            if not extreme_changes.empty:
                anomalies.append({
                    'type': 'extreme_change',
                    'count': len(extreme_changes),
                    'examples': extreme_changes.head(5).to_dict('records')
                })
            
            return {
                'check': 'price_anomalies',
                'status': 'warning' if anomalies else 'pass',
                'anomaly_count': len(anomalies),
                'anomalies': anomalies
            }
            
        except Exception as e:
            logger.error(f"Failed price anomaly check", extra={'error': str(e)})
            return {
                'check': 'price_anomalies',
                'status': 'error'
            }
    
    def save_metrics(self, metrics: List[Dict[str, Any]]) -> None:
        """
        Save quality metrics to database.
        
        Args:
            metrics: List of metric dictionaries
        """
        try:
            check_date = datetime.now().date()
            
            records = []
            for metric in metrics:
                record = {
                    'check_date': check_date,
                    'table_name': metric.get('table', 'multiple'),
                    'metric_name': metric['check'],
                    'metric_value': metric.get('total_rows', metric.get('anomaly_count', 0)),
                    'status': metric['status'],
                    'details': metric
                }
                records.append(record)
            
            # Use :param syntax for SQLAlchemy 2.0
            query = """
            INSERT INTO data_quality_metrics (check_date, table_name, metric_name, metric_value, status, details)
            VALUES (:check_date, :table_name, :metric_name, :metric_value, :status, :details::jsonb)
            ON CONFLICT (check_date, table_name, metric_name) DO UPDATE
            SET metric_value = EXCLUDED.metric_value,
                status = EXCLUDED.status,
                details = EXCLUDED.details;
            """
            
            db_manager.execute_many(query, records)
            logger.info(f"Saved {len(records)} quality metrics")
            
        except Exception as e:
            logger.error(f"Failed to save metrics", extra={'error': str(e)})
    
    def run(self) -> None:
        """Run all data quality checks."""
        logger.info("Starting data quality job")
        
        metrics = []
        
        # Check daily_candles table
        metrics.append(self.check_missing_data('daily_candles'))
        metrics.append(self.check_null_values('daily_candles', ['ticker', 'date', 'close']))
        metrics.append(self.check_data_freshness('daily_candles', max_age_hours=48))
        
        # Check technical_indicators_warehouse
        metrics.append(self.check_missing_data('technical_indicators_warehouse'))
        metrics.append(self.check_data_freshness('technical_indicators_warehouse', max_age_hours=48))
        
        # Check for price anomalies
        metrics.append(self.check_price_anomalies())
        
        # Save metrics
        self.save_metrics(metrics)
        
        # Log summary
        failed = [m for m in metrics if m['status'] == 'fail']
        warnings = [m for m in metrics if m['status'] == 'warning']
        
        logger.info(f"Data quality job completed", extra={
            'total_checks': len(metrics),
            'failed': len(failed),
            'warnings': len(warnings)
        })
        
        if failed:
            logger.error(f"Failed checks: {[m['check'] for m in failed]}")
        if warnings:
            logger.warning(f"Warning checks: {[m['check'] for m in warnings]}")


if __name__ == "__main__":
    job = DataQualityJob()
    job.run()

