from __future__ import annotations

import datetime as dt
import logging
from typing import Any, Dict, List

import requests

logger = logging.getLogger(__name__)


def call_stock_api(
    ticker: str,
    api_key: str,
    base_url: str = "https://www.alphavantage.co/query",
    function: str = "TIME_SERIES_DAILY_ADJUSTED",
    outputsize: str = "full",
    timeout: int = 30,
) -> Dict[str, Any]:
    """
    Call the external stock API and return the parsed JSON response.

    This implementation targets the Alpha Vantage-style time series endpoint described
    in the README. You can adapt parameters to your actual provider if different.
    """
    params = {
        "function": function,
        "symbol": ticker,
        "outputsize": outputsize,
        "datatype": "json",
        "apikey": api_key,
    }

    logger.debug(f"Calling API for ticker {ticker} with function {function}")
    response = requests.get(base_url, params=params, timeout=timeout)
    response.raise_for_status()
    data = response.json()
    
    # Check for API error messages (Alpha Vantage returns error info in JSON)
    if "Error Message" in data or "Note" in data:
        error_msg = data.get("Error Message") or data.get("Note", "Unknown API error")
        logger.error(f"API error for ticker {ticker}: {error_msg}")
        raise ValueError(f"API error: {error_msg}")
    
    return data


def parse_response(response_json: Dict[str, Any]) -> List[Dict[str, str]]:
    """
    Parse API JSON into a list of raw row dicts with string values.

    Output schema (per-row) before transform step:
        {
            "date": "YYYY-MM-DD",
            "open": "165.5000",
            "high": "167.0000",
            "low": "164.7500",
            "close": "166.2000",
            "volume": "3456789",
        }
    """
    time_series_key = None
    # Alpha Vantage uses keys like "Time Series (Daily)"
    for key in response_json.keys():
        if "Time Series" in key:
            time_series_key = key
            break

    if not time_series_key:
        # Unexpected payload; return empty list and let caller decide how to handle
        return []

    series = response_json.get(time_series_key, {})
    rows: List[Dict[str, str]] = []

    for date_str, daily_values in series.items():
        rows.append(
            {
                "date": date_str,
                "open": daily_values.get("1. open") or daily_values.get("open", ""),
                "high": daily_values.get("2. high") or daily_values.get("high", ""),
                "low": daily_values.get("3. low") or daily_values.get("low", ""),
                "close": daily_values.get("4. close") or daily_values.get("close", ""),
                "volume": daily_values.get("5. volume") or daily_values.get("volume", ""),
            }
        )

    return rows


def _within_range(date_str: str, start_date: str | None, end_date: str | None) -> bool:
    """
    Check if date_str is between start_date and end_date (inclusive).
    Dates are ISO strings: YYYY-MM-DD.
    """
    date = dt.date.fromisoformat(date_str)

    if start_date:
        start = dt.date.fromisoformat(start_date)
        if date < start:
            return False

    if end_date:
        end = dt.date.fromisoformat(end_date)
        if date > end:
            return False

    return True


def extract_stock_data(
    ticker: str,
    api_key: str,
    start_date: str | None = None,
    end_date: str | None = None,
    base_url: str = "https://www.alphavantage.co/query",
) -> List[Dict[str, str]]:
    """
    High-level extract function used by the DAG and tests.

    - Calls the stock API for the given ticker.
    - Parses the response into a list of raw rows (strings for all values).
    - Optionally filters rows by [start_date, end_date] inclusive if provided.
    """
    raw_json = call_stock_api(ticker=ticker, api_key=api_key, base_url=base_url)
    raw_rows = parse_response(raw_json)

    if not start_date and not end_date:
        return raw_rows

    filtered_rows = [
        row
        for row in raw_rows
        if _within_range(row["date"], start_date=start_date, end_date=end_date)
    ]
    return filtered_rows

