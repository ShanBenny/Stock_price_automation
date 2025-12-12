"""
Stock Market Data Pipeline DAG
Orchestrates daily fetching and storage of stock market data
"""

from datetime import datetime, timedelta
import os
import sys
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.utils.dates import days_ago

# Add scripts directory to Python path
sys.path.insert(0, '/opt/airflow/scripts')

from fetch_stock_data import StockDataProcessor

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
    'retry_exponential_backoff': True,
    'max_retry_delay': timedelta(minutes=30),
}

# DAG definition
dag = DAG(
    'stock_market_pipeline',
    default_args=default_args,
    description='Fetch and store stock market data from Alpha Vantage',
    schedule_interval='0 16 * * 1-5',  # 4 PM EST, Monday-Friday (market days)
    start_date=days_ago(1),
    catchup=False,
    tags=['stock', 'data-pipeline', 'alpha-vantage'],
)


def validate_config(**context):
    """Validate API and database configuration"""
    import logging
    logger = logging.getLogger(__name__)
    
    try:
        processor = StockDataProcessor()
        
        if not processor.validate_configuration():
            raise ValueError("Configuration validation failed")
        
        logger.info("Configuration validated successfully")
        
        # Push validation status to XCom
        context['task_instance'].xcom_push(key='config_valid', value=True)
        
    except Exception as e:
        logger.error(f"Configuration validation error: {e}")
        raise


def fetch_stock_data(**context):
    """Fetch stock data from Alpha Vantage API"""
    import logging
    logger = logging.getLogger(__name__)
    
    try:
        # Get configuration from environment
        symbol = os.getenv("STOCK_SYMBOL", "AAPL")
        outputsize = os.getenv("STOCK_OUTPUTSIZE", "compact")
        
        logger.info(f"Fetching data for {symbol}")
        
        # Initialize processor
        processor = StockDataProcessor()
        
        # Fetch data
        raw_data = processor.api_client.get_daily_time_series(symbol, outputsize)
        
        if not raw_data:
            raise ValueError("Failed to fetch data from API")
        
        # Push raw data to XCom for next task
        context['task_instance'].xcom_push(key='raw_data', value=raw_data)
        context['task_instance'].xcom_push(key='symbol', value=symbol)
        
        logger.info(f"Successfully fetched data for {symbol}")
        
    except Exception as e:
        logger.error(f"Error fetching stock data: {e}")
        raise


def parse_and_validate(**context):
    """Parse and validate fetched data"""
    import logging
    logger = logging.getLogger(__name__)
    
    try:
        # Get data from previous task
        ti = context['task_instance']
        raw_data = ti.xcom_pull(task_ids='fetch_data', key='raw_data')
        symbol = ti.xcom_pull(task_ids='fetch_data', key='symbol')
        
        if not raw_data:
            raise ValueError("No data received from fetch task")
        
        logger.info(f"Parsing data for {symbol}")
        
        # Initialize processor
        processor = StockDataProcessor()
        
        # Parse data
        parsed_data = processor.parse_time_series_data(raw_data, symbol)
        
        if not parsed_data:
            raise ValueError("No valid data after parsing")
        
        logger.info(f"Parsed {len(parsed_data)} records for {symbol}")
        
        # Push parsed data to XCom
        ti.xcom_push(key='parsed_data', value=parsed_data)
        ti.xcom_push(key='record_count', value=len(parsed_data))
        
    except Exception as e:
        logger.error(f"Error parsing data: {e}")
        raise


def store_in_database(**context):
    """Store parsed data in PostgreSQL database"""
    import logging
    logger = logging.getLogger(__name__)
    
    try:
        # Get data from previous task
        ti = context['task_instance']
        parsed_data = ti.xcom_pull(task_ids='parse_data', key='parsed_data')
        symbol = ti.xcom_pull(task_ids='fetch_data', key='symbol')
        
        if not parsed_data:
            raise ValueError("No parsed data received")
        
        logger.info(f"Storing {len(parsed_data)} records for {symbol}")
        
        # Initialize processor
        processor = StockDataProcessor()
        
        # Store data
        rows_affected = processor.db_manager.upsert_stock_data(parsed_data)
        
        logger.info(f"Stored {rows_affected} records for {symbol}")
        
        # Push results to XCom
        ti.xcom_push(key='rows_affected', value=rows_affected)
        
    except Exception as e:
        logger.error(f"Error storing data: {e}")
        raise


def verify_data_quality(**context):
    """Verify data quality after storage"""
    import logging
    logger = logging.getLogger(__name__)
    
    try:
        # Get symbol from previous tasks
        ti = context['task_instance']
        symbol = ti.xcom_pull(task_ids='fetch_data', key='symbol')
        rows_affected = ti.xcom_pull(task_ids='store_data', key='rows_affected')
        
        logger.info(f"Verifying data quality for {symbol}")
        
        # Initialize processor
        processor = StockDataProcessor()
        
        # Validate data quality
        if not processor.db_manager.validate_data_quality(symbol, min_records=1):
            raise ValueError(f"Data quality validation failed for {symbol}")
        
        # Get total record count
        total_records = processor.db_manager.get_record_count(symbol)
        latest_date = processor.db_manager.get_latest_date(symbol)
        
        logger.info(
            f"Data quality verified for {symbol}: "
            f"{total_records} total records, latest date: {latest_date}"
        )
        
        # Push verification results to XCom
        ti.xcom_push(key='total_records', value=total_records)
        ti.xcom_push(key='latest_date', value=latest_date)
        ti.xcom_push(key='verification_passed', value=True)
        
    except Exception as e:
        logger.error(f"Data quality verification failed: {e}")
        raise


def log_pipeline_summary(**context):
    """Log summary of pipeline execution"""
    import logging
    logger = logging.getLogger(__name__)
    
    try:
        ti = context['task_instance']
        
        # Gather execution metrics
        symbol = ti.xcom_pull(task_ids='fetch_data', key='symbol')
        record_count = ti.xcom_pull(task_ids='parse_data', key='record_count')
        rows_affected = ti.xcom_pull(task_ids='store_data', key='rows_affected')
        total_records = ti.xcom_pull(task_ids='verify_data', key='total_records')
        latest_date = ti.xcom_pull(task_ids='verify_data', key='latest_date')
        
        # Log summary
        summary = f"""
        ========================================
        Stock Market Pipeline Execution Summary
        ========================================
        Symbol: {symbol}
        Records Fetched: {record_count}
        Rows Affected: {rows_affected}
        Total Records in DB: {total_records}
        Latest Date: {latest_date}
        Execution Time: {context['execution_date']}
        ========================================
        """
        
        logger.info(summary)
        print(summary)
        
    except Exception as e:
        logger.warning(f"Error logging summary: {e}")
        # Don't fail the pipeline for logging errors


# Define tasks
validate_config_task = PythonOperator(
    task_id='validate_config',
    python_callable=validate_config,
    provide_context=True,
    dag=dag,
)

fetch_data_task = PythonOperator(
    task_id='fetch_data',
    python_callable=fetch_stock_data,
    provide_context=True,
    dag=dag,
)

parse_data_task = PythonOperator(
    task_id='parse_data',
    python_callable=parse_and_validate,
    provide_context=True,
    dag=dag,
)

store_data_task = PythonOperator(
    task_id='store_data',
    python_callable=store_in_database,
    provide_context=True,
    dag=dag,
)

verify_data_task = PythonOperator(
    task_id='verify_data',
    python_callable=verify_data_quality,
    provide_context=True,
    dag=dag,
)

log_summary_task = PythonOperator(
    task_id='log_summary',
    python_callable=log_pipeline_summary,
    provide_context=True,
    dag=dag,
)

# Define task dependencies
validate_config_task >> fetch_data_task >> parse_data_task >> store_data_task >> verify_data_task >> log_summary_task
