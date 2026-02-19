from __future__ import annotations

from typing import Any, Dict, List


def remove_duplicates(rows: List[Dict[str, Any]], key_fields: List[str] = None) -> List[Dict[str, Any]]:
    """
    Remove duplicate rows based on key fields (default: date + ticker if present).
    
    Keeps the first occurrence of each unique combination.
    """
    if key_fields is None:
        key_fields = ["date"]
        if any("ticker" in row for row in rows):
            key_fields.append("ticker")
    
    seen = set()
    deduplicated: List[Dict[str, Any]] = []
    
    for row in rows:
        # Create a tuple of key field values for comparison
        key_tuple = tuple(str(row.get(field, "")) for field in key_fields)
        
        if key_tuple not in seen:
            seen.add(key_tuple)
            deduplicated.append(row)
    
    return deduplicated


def detect_outliers(rows: List[Dict[str, Any]], field: str, method: str = "iqr") -> List[int]:
    """
    Detect outlier indices using IQR (Interquartile Range) method.
    
    Returns list of indices that are outliers.
    """
    values = []
    for i, row in enumerate(rows):
        val = row.get(field)
        if val is not None and isinstance(val, (int, float)):
            values.append((i, val))
    
    if len(values) < 4:  # Need at least 4 points for IQR
        return []
    
    sorted_values = sorted(values, key=lambda x: x[1])
    q1_idx = len(sorted_values) // 4
    q3_idx = (3 * len(sorted_values)) // 4
    
    q1 = sorted_values[q1_idx][1]
    q3 = sorted_values[q3_idx][1]
    iqr = q3 - q1
    
    lower_bound = q1 - 1.5 * iqr
    upper_bound = q3 + 1.5 * iqr
    
    outliers = [
        idx for idx, val in values
        if val < lower_bound or val > upper_bound
    ]
    
    return outliers


def handle_missing_values(
    rows: List[Dict[str, Any]],
    strategy: str = "drop",
    fill_value: Any = None,
) -> List[Dict[str, Any]]:
    """
    Handle missing values in price/volume fields.
    
    Strategies:
    - "drop": Remove rows with missing critical fields (open, high, low, close)
    - "forward_fill": Fill with previous row's value (for time series)
    - "fill": Fill with a constant value
    """
    critical_fields = ["open", "high", "low", "close"]
    
    if strategy == "drop":
        cleaned = []
        for row in rows:
            # Keep row if all critical fields are present
            if all(
                row.get(field) is not None
                and row.get(field) != ""
                for field in critical_fields
            ):
                cleaned.append(row)
        return cleaned
    
    elif strategy == "forward_fill":
        cleaned = []
        last_values = {}
        for row in rows:
            row_copy = dict(row)
            for field in critical_fields:
                if row_copy.get(field) is None or row_copy.get(field) == "":
                    if field in last_values:
                        row_copy[field] = last_values[field]
                    elif fill_value is not None:
                        row_copy[field] = fill_value
                else:
                    last_values[field] = row_copy[field]
            cleaned.append(row_copy)
        return cleaned
    
    elif strategy == "fill":
        cleaned = []
        for row in rows:
            row_copy = dict(row)
            for field in critical_fields:
                if row_copy.get(field) is None or row_copy.get(field) == "":
                    row_copy[field] = fill_value
            cleaned.append(row_copy)
        return cleaned
    
    return rows


def clean_rows(
    rows: List[Dict[str, Any]],
    remove_dups: bool = True,
    handle_missing: str = "drop",
    remove_outliers: bool = False,
) -> List[Dict[str, Any]]:
    """
    Comprehensive data cleaning pipeline.
    
    Steps:
    1. Remove duplicates (by date, or date+ticker)
    2. Handle missing values
    3. Optionally remove outliers (if enabled)
    
    Returns cleaned rows ready for transformation.
    """
    cleaned = rows
    
    # Step 1: Remove duplicates
    if remove_dups:
        cleaned = remove_duplicates(cleaned)
    
    # Step 2: Handle missing values
    cleaned = handle_missing_values(cleaned, strategy=handle_missing)
    
    # Step 3: Remove outliers (optional, can be aggressive)
    if remove_outliers and cleaned:
        # Detect outliers in close price
        outlier_indices = detect_outliers(cleaned, field="close")
        # Remove outliers (in reverse to preserve indices)
        for idx in sorted(outlier_indices, reverse=True):
            if idx < len(cleaned):
                cleaned.pop(idx)
    
    return cleaned
