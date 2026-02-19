from __future__ import annotations

from typing import Dict, List


def validate_rows(
    rows: List[Dict[str, object]],
    min_rows: int = 1,
    required_fields: list[str] | None = None,
) -> None:
    """
    Basic data quality checks on transformed rows before loading to BigQuery.

    - Ensures at least `min_rows` rows are present (default: 1).
    - Ensures required fields are present and non-null on all rows.
    """
    if required_fields is None:
        required_fields = ["trade_date", "ticker", "close"]

    row_count = len(rows)
    if row_count < min_rows:
        raise ValueError(f"Data quality check failed: expected at least {min_rows} rows, got {row_count}")

    for idx, row in enumerate(rows):
        for field in required_fields:
            if field not in row:
                raise ValueError(f"Row {idx} is missing required field '{field}'")
            if row[field] is None or row[field] == "":
                raise ValueError(f"Row {idx} has null/empty value for required field '{field}'")

