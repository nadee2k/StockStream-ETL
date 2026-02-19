from __future__ import annotations

from typing import Any, Dict, List


def normalize_field_names(row: Dict[str, Any]) -> Dict[str, Any]:
    """
    Normalize field names from various API formats to a common schema.
    
    Handles variations like:
    - "1. open" -> "open"
    - "Open" -> "open"
    - "OPEN_PRICE" -> "open"
    """
    normalized: Dict[str, Any] = {}
    field_mapping = {
        # Date variations
        "date": "date",
        "Date": "date",
        "DATE": "date",
        "trade_date": "date",
        "timestamp": "date",
        # Price variations
        "open": "open",
        "Open": "open",
        "OPEN": "open",
        "1. open": "open",
        "open_price": "open",
        "high": "high",
        "High": "high",
        "HIGH": "high",
        "2. high": "high",
        "high_price": "high",
        "low": "low",
        "Low": "low",
        "LOW": "low",
        "3. low": "low",
        "low_price": "low",
        "close": "close",
        "Close": "close",
        "CLOSE": "close",
        "4. close": "close",
        "close_price": "close",
        "adjusted_close": "adjusted_close",
        "5. adjusted close": "adjusted_close",
        # Volume variations
        "volume": "volume",
        "Volume": "volume",
        "VOLUME": "volume",
        "5. volume": "volume",
        "6. volume": "volume",
    }
    
    for key, value in row.items():
        normalized_key = field_mapping.get(key, key.lower())
        normalized[normalized_key] = value
    
    return normalized


def preprocess_rows(raw_rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """
    Preprocess raw extracted rows:
    1. Normalize field names across different API formats
    2. Remove completely empty rows
    3. Ensure consistent structure
    
    This runs BEFORE data cleaning and transformation.
    """
    preprocessed: List[Dict[str, Any]] = []
    
    for row in raw_rows:
        # Skip completely empty rows
        if not row or all(v is None or v == "" for v in row.values()):
            continue
        
        # Normalize field names
        normalized = normalize_field_names(row)
        
        # Only keep rows that have at least a date field
        if "date" in normalized and normalized["date"]:
            preprocessed.append(normalized)
    
    return preprocessed
