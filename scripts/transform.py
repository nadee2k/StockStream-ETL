from __future__ import annotations

import datetime as dt
from typing import Any, Dict, List


def parse_date(date_str: str) -> dt.date:
    """Parse ISO date strings (YYYY-MM-DD) into date objects."""
    return dt.date.fromisoformat(date_str)


def current_utc_timestamp() -> dt.datetime:
    """Return the current UTC timestamp (timezone-aware, UTC-based)."""
    return dt.datetime.now(dt.timezone.utc)


def transform_rows(raw_rows: List[Dict[str, Any]], ticker: str) -> List[Dict[str, object]]:
    """
    Transform raw string rows from the extract step into typed, BigQuery-ready records.

    Input per row (example):
        {
            "date": "2024-01-05",
            "open": "165.5000",
            "high": "167.0000",
            "low": "164.7500",
            "close": "166.2000",
            "volume": "3456789",
        }

    Output per row:
        {
            "trade_date": date,         # dt.date
            "ticker": str,
            "open": float,
            "high": float,
            "low": float,
            "close": float,
            "volume": int,
            "ingestion_timestamp": dt.datetime,  # UTC
        }
    """
    transformed: List[Dict[str, object]] = []
    now = current_utc_timestamp()

    for row in raw_rows:
        try:
            trade_date = parse_date(row["date"])
            open_price = float(row["open"]) if row["open"] not in ("", None) else None
            high_price = float(row["high"]) if row["high"] not in ("", None) else None
            low_price = float(row["low"]) if row["low"] not in ("", None) else None
            close_price = float(row["close"]) if row["close"] not in ("", None) else None
            volume = int(row["volume"]) if row["volume"] not in ("", None) else None
        except (KeyError, ValueError, TypeError):
            # Skip rows that cannot be reconciled; data quality checks can be added later.
            continue

        transformed.append(
            {
                "trade_date": trade_date,
                "ticker": ticker,
                "open": open_price,
                "high": high_price,
                "low": low_price,
                "close": close_price,
                "volume": volume,
                "ingestion_timestamp": now,
            }
        )

    return transformed

