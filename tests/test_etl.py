from __future__ import annotations

from typing import Any, Dict, List

import pytest

from scripts.clean import clean_rows, detect_outliers, handle_missing_values, remove_duplicates
from scripts.extract import extract_stock_data, parse_response
from scripts.load import load_to_bigquery
from scripts.preprocess import normalize_field_names, preprocess_rows
from scripts.transform import transform_rows
from scripts.quality import validate_rows


@pytest.fixture
def sample_api_response() -> Dict[str, Any]:
    return {
        "Meta Data": {
            "1. Information": "Daily Prices (open, high, low, close) and Volumes",
            "2. Symbol": "IBM",
        },
        "Time Series (Daily)": {
            "2024-01-05": {
                "1. open": "165.5000",
                "2. high": "167.0000",
                "3. low": "164.7500",
                "4. close": "166.2000",
                "5. volume": "3456789",
            },
            "2024-01-04": {
                "1. open": "160.0000",
                "2. high": "162.0000",
                "3. low": "159.5000",
                "4. close": "161.0000",
                "5. volume": "1234567",
            },
        },
    }


def test_parse_response_basic(sample_api_response: Dict[str, Any]) -> None:
    rows = parse_response(sample_api_response)
    assert len(rows) == 2

    dates = {row["date"] for row in rows}
    assert dates == {"2024-01-05", "2024-01-04"}

    row_2024_01_05 = next(row for row in rows if row["date"] == "2024-01-05")
    assert row_2024_01_05["open"] == "165.5000"
    assert row_2024_01_05["volume"] == "3456789"


def test_extract_stock_data_filters_by_date(
    monkeypatch: pytest.MonkeyPatch, sample_api_response: Dict[str, Any]
) -> None:
    def fake_call_stock_api(*_: Any, **__: Any) -> Dict[str, Any]:
        return sample_api_response

    # Patch call_stock_api inside the extract module so we don't hit the real API
    monkeypatch.setattr("scripts.extract.call_stock_api", fake_call_stock_api)

    rows = extract_stock_data(
        ticker="IBM",
        api_key="dummy",
        start_date="2024-01-05",
        end_date="2024-01-05",
    )

    assert len(rows) == 1
    assert rows[0]["date"] == "2024-01-05"


def test_transform_rows_happy_path(sample_api_response: Dict[str, Any]) -> None:
    raw_rows: List[Dict[str, str]] = parse_response(sample_api_response)
    transformed = transform_rows(raw_rows, ticker="IBM")

    # We expect two rows back, both with correct types and ticker
    assert len(transformed) == 2

    any_row = transformed[0]
    assert any_row["ticker"] == "IBM"
    assert hasattr(any_row["trade_date"], "year")
    assert isinstance(any_row["open"], float)
    assert isinstance(any_row["volume"], int)
    assert any_row["ingestion_timestamp"] is not None


def test_load_to_bigquery_early_return_on_empty_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    class DummyClient:
        def __init__(self, *_: Any, **__: Any) -> None:
            raise AssertionError("Client should not be instantiated for empty rows")

    monkeypatch.setattr("scripts.load.bigquery.Client", DummyClient)

    # Should not raise and should not instantiate the client
    load_to_bigquery(
        rows=[],
        project_id="dummy-project",
        dataset="stock_market",
        table="daily_prices",
    )


def test_load_to_bigquery_happy_path(monkeypatch: pytest.MonkeyPatch) -> None:
    captured = {}

    class FakeClient:
        def __init__(self, project: str) -> None:
            captured["project"] = project

        def insert_rows_json(self, table_id: str, rows: List[Dict[str, object]]) -> list:
            captured["table_id"] = table_id
            captured["rows"] = rows
            return []  # no errors

    monkeypatch.setattr("scripts.load.bigquery.Client", FakeClient)

    rows = [
        {
            "trade_date": "2024-01-05",
            "ticker": "IBM",
            "open": 165.5,
            "high": 167.0,
            "low": 164.75,
            "close": 166.2,
            "volume": 3456789,
            "ingestion_timestamp": "2024-01-06T00:00:00Z",
        }
    ]

    load_to_bigquery(
        rows=rows,
        project_id="dummy-project",
        dataset="stock_market",
        table="daily_prices",
    )

    assert captured["project"] == "dummy-project"
    assert captured["table_id"] == "dummy-project.stock_market.daily_prices"
    assert captured["rows"] == rows


def test_validate_rows_happy_path() -> None:
    rows: List[Dict[str, object]] = [
        {
            "trade_date": "2024-01-05",
            "ticker": "IBM",
            "close": 166.2,
        }
    ]
    # Should not raise
    validate_rows(rows, min_rows=1, required_fields=["trade_date", "ticker", "close"])


def test_validate_rows_raises_on_insufficient_rows() -> None:
    with pytest.raises(ValueError):
        validate_rows([], min_rows=1)


def test_validate_rows_raises_on_missing_field() -> None:
    rows: List[Dict[str, object]] = [
        {
            "trade_date": "2024-01-05",
            # ticker missing
            "close": 166.2,
        }
    ]
    with pytest.raises(ValueError):
        validate_rows(rows, min_rows=1, required_fields=["trade_date", "ticker", "close"])


# Preprocessing tests
def test_normalize_field_names() -> None:
    row = {
        "1. open": "165.5",
        "2. high": "167.0",
        "Date": "2024-01-05",
        "VOLUME": "1000000",
    }
    normalized = normalize_field_names(row)
    assert normalized["open"] == "165.5"
    assert normalized["high"] == "167.0"
    assert normalized["date"] == "2024-01-05"
    assert normalized["volume"] == "1000000"


def test_preprocess_rows_removes_empty_rows() -> None:
    rows = [
        {"date": "2024-01-05", "open": "165.5"},
        {},  # Empty row
        {"date": "", "open": None},  # Effectively empty
        {"date": "2024-01-06", "open": "166.0"},
    ]
    preprocessed = preprocess_rows(rows)
    assert len(preprocessed) == 2
    assert all("date" in row for row in preprocessed)


def test_preprocess_rows_normalizes_fields() -> None:
    rows = [
        {"Date": "2024-01-05", "1. open": "165.5", "2. high": "167.0"},
    ]
    preprocessed = preprocess_rows(rows)
    assert len(preprocessed) == 1
    assert preprocessed[0]["date"] == "2024-01-05"
    assert preprocessed[0]["open"] == "165.5"
    assert preprocessed[0]["high"] == "167.0"


# Cleaning tests
def test_remove_duplicates() -> None:
    rows = [
        {"date": "2024-01-05", "ticker": "AAPL", "close": "150.0"},
        {"date": "2024-01-05", "ticker": "AAPL", "close": "150.0"},  # Duplicate
        {"date": "2024-01-06", "ticker": "AAPL", "close": "151.0"},
    ]
    deduplicated = remove_duplicates(rows, key_fields=["date", "ticker"])
    assert len(deduplicated) == 2


def test_handle_missing_values_drop() -> None:
    rows = [
        {"date": "2024-01-05", "open": "150.0", "high": "151.0", "low": "149.0", "close": "150.5"},
        {"date": "2024-01-06", "open": None, "high": "151.0", "low": "149.0", "close": "150.5"},  # Missing open
        {"date": "2024-01-07", "open": "152.0", "high": "153.0", "low": "151.0", "close": "152.5"},
    ]
    cleaned = handle_missing_values(rows, strategy="drop")
    assert len(cleaned) == 2  # Row with missing open should be dropped


def test_handle_missing_values_forward_fill() -> None:
    rows = [
        {"date": "2024-01-05", "open": "150.0", "high": "151.0", "low": "149.0", "close": "150.5"},
        {"date": "2024-01-06", "open": None, "high": "151.0", "low": "149.0", "close": "150.5"},
    ]
    cleaned = handle_missing_values(rows, strategy="forward_fill")
    assert len(cleaned) == 2
    assert cleaned[1]["open"] == "150.0"  # Should be forward-filled


def test_detect_outliers() -> None:
    rows = [
        {"date": "2024-01-01", "close": 100.0},
        {"date": "2024-01-02", "close": 102.0},
        {"date": "2024-01-03", "close": 101.0},
        {"date": "2024-01-04", "close": 103.0},
        {"date": "2024-01-05", "close": 200.0},  # Outlier
    ]
    outlier_indices = detect_outliers(rows, field="close")
    assert len(outlier_indices) > 0
    assert 4 in outlier_indices  # Index of outlier row


def test_clean_rows_comprehensive() -> None:
    rows = [
        {"date": "2024-01-05", "ticker": "AAPL", "open": "150.0", "high": "151.0", "low": "149.0", "close": "150.5"},
        {"date": "2024-01-05", "ticker": "AAPL", "open": "150.0", "high": "151.0", "low": "149.0", "close": "150.5"},  # Duplicate
        {"date": "2024-01-06", "open": None, "high": "151.0", "low": "149.0", "close": "150.5"},  # Missing open
    ]
    cleaned = clean_rows(rows, remove_dups=True, handle_missing="drop", remove_outliers=False)
    assert len(cleaned) == 1  # Duplicate removed, missing value row removed


