from __future__ import annotations

import json
import logging
import os
import time
from datetime import datetime, timedelta
from typing import Any, Dict, List

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator

from scripts.clean import clean_rows
from scripts.load import load_to_bigquery
from scripts.preprocess import preprocess_rows
from scripts.quality import validate_rows
from scripts.sources import get_source
from scripts.transform import transform_rows

logger = logging.getLogger(__name__)


def _get_tickers() -> List[str]:
    tickers_raw = os.getenv("STOCK_TICKERS", "AAPL").strip()
    return [t.strip() for t in tickers_raw.split(",") if t.strip()]


def extract_task(context: Dict[str, Any]) -> Dict[str, List[Dict[str, Any]]]:
    """
    Extract raw rows for each ticker from configured data source.
    
    Returns: {ticker: [raw_rows]}
    
    Supports multiple data sources via DATA_SOURCE env var (default: "alpha_vantage").
    """
    source_type = os.getenv("DATA_SOURCE", "alpha_vantage").lower()
    api_key = os.environ.get("STOCK_API_KEY")
    if not api_key:
        raise ValueError("STOCK_API_KEY environment variable is required")
    
    base_url = os.getenv("STOCK_API_BASE_URL", "https://www.alphavantage.co/query")
    rate_limit_delay = float(os.getenv("API_RATE_LIMIT_DELAY", "1.0"))  # seconds between calls

    # Get data source instance
    source = get_source(
        source_type=source_type,
        api_key=api_key,
        base_url=base_url,
    )

    execution_date = context["logical_date"].date()
    # For simplicity, extract for the single execution date (incremental pattern).
    start_date = end_date = execution_date.isoformat()

    tickers = _get_tickers()
    logger.info(f"Extracting data for {len(tickers)} ticker(s): {tickers} on {execution_date}")

    results: Dict[str, List[Dict[str, Any]]] = {}
    for i, ticker in enumerate(tickers):
        logger.info(f"Extracting data for ticker {ticker} ({i+1}/{len(tickers)})")
        try:
            rows = source.extract(
                ticker=ticker,
                start_date=start_date,
                end_date=end_date,
            )
            results[ticker] = rows
            logger.info(f"Extracted {len(rows)} row(s) for ticker {ticker}")
            
            # Rate limiting: sleep between API calls (except for the last one)
            if i < len(tickers) - 1:
                time.sleep(rate_limit_delay)
        except Exception as e:
            logger.error(f"Failed to extract data for ticker {ticker}: {e}")
            raise

    total_rows = sum(len(rows) for rows in results.values())
    logger.info(f"Extraction complete: {total_rows} total row(s) across {len(tickers)} ticker(s)")
    return results


def preprocess_task(context: Dict[str, Any]) -> Dict[str, List[Dict[str, Any]]]:
    """
    Preprocess raw extracted rows: normalize field names, remove empty rows.
    
    Handles different API formats and harmonizes them to a common schema.
    """
    from airflow.models import TaskInstance
    
    ti: TaskInstance = context["ti"]
    raw_result: Dict[str, List[Dict[str, Any]]] = ti.xcom_pull(task_ids="extract_stock_data") or {}
    
    total_before = sum(len(rows) for rows in raw_result.values())
    logger.info(f"Preprocessing {total_before} raw row(s)")
    
    preprocessed_result: Dict[str, List[Dict[str, Any]]] = {}
    for ticker, raw_rows in raw_result.items():
        preprocessed = preprocess_rows(raw_rows)
        preprocessed_result[ticker] = preprocessed
        logger.info(f"Preprocessed {len(raw_rows)} -> {len(preprocessed)} row(s) for ticker {ticker}")
    
    total_after = sum(len(rows) for rows in preprocessed_result.values())
    logger.info(f"Preprocessing complete: {total_before} -> {total_after} row(s)")
    return preprocessed_result


def clean_task(context: Dict[str, Any]) -> Dict[str, List[Dict[str, Any]]]:
    """
    Clean preprocessed rows: remove duplicates, handle missing values, optionally remove outliers.
    """
    from airflow.models import TaskInstance
    
    ti: TaskInstance = context["ti"]
    preprocessed_result: Dict[str, List[Dict[str, Any]]] = ti.xcom_pull(task_ids="preprocess_data") or {}
    
    total_before = sum(len(rows) for rows in preprocessed_result.values())
    logger.info(f"Cleaning {total_before} preprocessed row(s)")
    
    # Get cleaning strategy from env (default: "drop" missing values, remove duplicates)
    handle_missing_strategy = os.getenv("CLEAN_MISSING_STRATEGY", "drop")
    remove_outliers = os.getenv("REMOVE_OUTLIERS", "false").lower() == "true"
    logger.info(f"Cleaning strategy: handle_missing={handle_missing_strategy}, remove_outliers={remove_outliers}")
    
    cleaned_result: Dict[str, List[Dict[str, Any]]] = {}
    for ticker, preprocessed_rows in preprocessed_result.items():
        cleaned = clean_rows(
            preprocessed_rows,
            remove_dups=True,
            handle_missing=handle_missing_strategy,
            remove_outliers=remove_outliers,
        )
        cleaned_result[ticker] = cleaned
        logger.info(f"Cleaned {len(preprocessed_rows)} -> {len(cleaned)} row(s) for ticker {ticker}")
    
    total_after = sum(len(rows) for rows in cleaned_result.values())
    logger.info(f"Cleaning complete: {total_before} -> {total_after} row(s)")
    return cleaned_result


def transform_task(context: Dict[str, Any]) -> List[Dict[str, Any]]:
    """
    Transform cleaned rows from XCom into BigQuery-ready rows.

    We flatten across tickers and attach the ticker symbol to each row.
    """
    from airflow.models import TaskInstance
    
    ti: TaskInstance = context["ti"]
    cleaned_result: Dict[str, List[Dict[str, Any]]] = ti.xcom_pull(task_ids="clean_data") or {}

    total_before = sum(len(rows) for rows in cleaned_result.values())
    logger.info(f"Transforming {total_before} cleaned row(s)")

    transformed_all: List[Dict[str, Any]] = []
    for ticker, cleaned_rows in cleaned_result.items():
        transformed = transform_rows(cleaned_rows, ticker=ticker)
        transformed_all.extend(transformed)
        logger.info(f"Transformed {len(cleaned_rows)} -> {len(transformed)} row(s) for ticker {ticker}")

    # PythonOperator will JSON-serialize; ensure it's serializable
    # by converting dates/datetimes to ISO strings.
    serializable: List[Dict[str, Any]] = []
    for row in transformed_all:
        row_copy = dict(row)
        row_copy["trade_date"] = row_copy["trade_date"].isoformat()
        # Handle timezone-aware datetime
        ts = row_copy["ingestion_timestamp"]
        if isinstance(ts, datetime):
            row_copy["ingestion_timestamp"] = ts.isoformat()
        else:
            row_copy["ingestion_timestamp"] = str(ts)
        serializable.append(row_copy)

    logger.info(f"Transformation complete: {len(transformed_all)} row(s) ready for BigQuery")
    return serializable


def load_task(context: Dict[str, Any]) -> None:
    """
    Load transformed rows from XCom into BigQuery.
    """
    from airflow.models import TaskInstance
    
    ti: TaskInstance = context["ti"]
    project_id = os.environ.get("GCP_PROJECT_ID")
    if not project_id:
        raise ValueError("GCP_PROJECT_ID environment variable is required")
    
    dataset = os.getenv("BQ_DATASET", "stock_market")
    table = os.getenv("BQ_TABLE", "daily_prices")

    transformed_rows: List[Dict[str, Any]] = ti.xcom_pull(task_ids="transform_stock_data") or []
    
    logger.info(f"Loading {len(transformed_rows)} row(s) into BigQuery: {project_id}.{dataset}.{table}")

    load_to_bigquery(
        rows=transformed_rows,
        project_id=project_id,
        dataset=dataset,
        table=table,
    )
    
    logger.info(f"Successfully loaded {len(transformed_rows)} row(s) into BigQuery")


def quality_check_task(context: Dict[str, Any]) -> None:
    """
    Perform basic data quality checks on transformed rows before loading.
    """
    from airflow.models import TaskInstance
    
    ti: TaskInstance = context["ti"]
    transformed_rows: List[Dict[str, Any]] = ti.xcom_pull(task_ids="transform_stock_data") or []
    
    logger.info(f"Running quality checks on {len(transformed_rows)} row(s)")
    # Example: require at least 1 row and non-null trade_date, ticker, close
    validate_rows(transformed_rows, min_rows=1)
    logger.info("Quality checks passed")


default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
}


with DAG(
    dag_id="stock_market_etl_dag",
    default_args=default_args,
    description="Daily stock ETL: extract from API, transform, and load into BigQuery",
    schedule_interval="0 6 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["stock", "bigquery", "etl"],
) as dag:
    start = EmptyOperator(task_id="start")

    extract = PythonOperator(
        task_id="extract_stock_data",
        python_callable=extract_task,
    )

    preprocess = PythonOperator(
        task_id="preprocess_data",
        python_callable=preprocess_task,
    )

    clean = PythonOperator(
        task_id="clean_data",
        python_callable=clean_task,
    )

    transform = PythonOperator(
        task_id="transform_stock_data",
        python_callable=transform_task,
    )

    quality_check = PythonOperator(
        task_id="quality_check",
        python_callable=quality_check_task,
    )

    load = PythonOperator(
        task_id="load_to_bigquery",
        python_callable=load_task,
    )

    end = EmptyOperator(task_id="end")

    # Complete ETL pipeline: Extract -> Preprocess -> Clean -> Transform -> Quality Check -> Load
    start >> extract >> preprocess >> clean >> transform >> quality_check >> load >> end

