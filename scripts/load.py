from __future__ import annotations

import logging
from typing import Dict, List

from google.cloud import bigquery

logger = logging.getLogger(__name__)


def load_to_bigquery(
    rows: List[Dict[str, object]],
    project_id: str,
    dataset: str,
    table: str,
    batch_size: int = 1000,
) -> None:
    """
    Load transformed rows into a BigQuery table.

    This uses the BigQuery Python client and streaming inserts via insert_rows_json.
    For larger volumes, you may prefer load jobs from GCS, but this keeps the
    implementation simple and matches the README's high-level description.
    
    Args:
        rows: List of row dictionaries to insert
        project_id: GCP project ID
        dataset: BigQuery dataset name
        table: BigQuery table name
        batch_size: Number of rows to insert per batch (default: 1000)
    """
    if not rows:
        logger.info("No rows to load, skipping BigQuery insert")
        return

    client = bigquery.Client(project=project_id)
    table_id = f"{project_id}.{dataset}.{table}"
    
    logger.info(f"Loading {len(rows)} row(s) into {table_id} in batches of {batch_size}")

    # Batch inserts for better performance and to avoid hitting limits
    total_errors = []
    for i in range(0, len(rows), batch_size):
        batch = rows[i : i + batch_size]
        batch_num = (i // batch_size) + 1
        total_batches = (len(rows) + batch_size - 1) // batch_size
        
        logger.debug(f"Inserting batch {batch_num}/{total_batches} ({len(batch)} rows)")
        errors = client.insert_rows_json(table_id, batch)  # type: ignore[arg-type]
        
        if errors:
            total_errors.extend(errors)
            logger.warning(f"Errors in batch {batch_num}: {errors}")
        else:
            logger.debug(f"Batch {batch_num} inserted successfully")
    
    if total_errors:
        # Raise an exception so Airflow can retry/fail the task visibly.
        error_count = len(total_errors)
        raise RuntimeError(
            f"Failed to insert {error_count} row(s) into {table_id}. "
            f"First few errors: {total_errors[:5]}"
        )
    
    logger.info(f"Successfully loaded {len(rows)} row(s) into {table_id}")

