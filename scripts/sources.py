from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any, Dict, List

from scripts.extract import extract_stock_data as alpha_vantage_extract


class StockDataSource(ABC):
    """
    Abstract base class for stock data sources.
    
    Each source (Alpha Vantage, Yahoo Finance, etc.) implements this interface
    to provide a unified way to extract data, regardless of the underlying API.
    """
    
    @abstractmethod
    def extract(
        self,
        ticker: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> List[Dict[str, Any]]:
        """
        Extract raw stock data for a ticker.
        
        Returns list of dicts with at least: date, open, high, low, close, volume
        (field names may vary; preprocessing will normalize them).
        """
        pass
    
    @abstractmethod
    def get_source_name(self) -> str:
        """Return a human-readable name for this source."""
        pass


class AlphaVantageSource(StockDataSource):
    """Alpha Vantage API implementation."""
    
    def __init__(self, api_key: str, base_url: str = "https://www.alphavantage.co/query"):
        self.api_key = api_key
        self.base_url = base_url
    
    def extract(
        self,
        ticker: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> List[Dict[str, Any]]:
        return alpha_vantage_extract(
            ticker=ticker,
            api_key=self.api_key,
            start_date=start_date,
            end_date=end_date,
            base_url=self.base_url,
        )
    
    def get_source_name(self) -> str:
        return "Alpha Vantage"


class YahooFinanceSource(StockDataSource):
    """
    Placeholder for Yahoo Finance API implementation.
    
    You can implement this using yfinance library or Yahoo Finance API.
    """
    
    def __init__(self):
        pass
    
    def extract(
        self,
        ticker: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> List[Dict[str, Any]]:
        # Placeholder - implement with yfinance or Yahoo Finance API
        # Example structure:
        # import yfinance as yf
        # stock = yf.Ticker(ticker)
        # hist = stock.history(start=start_date, end=end_date)
        # return convert_to_dict_list(hist)
        raise NotImplementedError("Yahoo Finance source not yet implemented")
    
    def get_source_name(self) -> str:
        return "Yahoo Finance"


def get_source(source_type: str = "alpha_vantage", **kwargs) -> StockDataSource:
    """
    Factory function to get a data source instance.
    
    Args:
        source_type: "alpha_vantage" or "yahoo_finance"
        **kwargs: Source-specific parameters (e.g., api_key for Alpha Vantage)
    
    Returns:
        StockDataSource instance
    """
    if source_type.lower() == "alpha_vantage":
        api_key = kwargs.get("api_key")
        if not api_key:
            raise ValueError("api_key required for Alpha Vantage source")
        base_url = kwargs.get("base_url", "https://www.alphavantage.co/query")
        return AlphaVantageSource(api_key=api_key, base_url=base_url)
    
    elif source_type.lower() == "yahoo_finance":
        return YahooFinanceSource()
    
    else:
        raise ValueError(f"Unknown source type: {source_type}")
