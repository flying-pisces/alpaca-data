"""
Historical Market Data Fetcher
Fetches historical data for stocks, options, crypto, and news
"""

from datetime import datetime, timedelta
from typing import List, Optional
import pandas as pd

from alpaca.data.historical import (
    StockHistoricalDataClient,
    CryptoHistoricalDataClient, 
    OptionHistoricalDataClient,
    NewsClient
)
from alpaca.data.requests import (
    StockBarsRequest,
    StockQuotesRequest,
    StockTradesRequest,
    CryptoBarsRequest,
    CryptoQuoteRequest,
    CryptoTradesRequest,
    OptionBarsRequest,
    OptionTradesRequest,
    NewsRequest
)
from alpaca.data.timeframe import TimeFrame
from ..config.credentials import API_KEY, API_SECRET


class HistoricalDataFetcher:
    """Fetches historical market data for all asset types"""
    
    def __init__(self, api_key: str = API_KEY, api_secret: str = API_SECRET):
        """Initialize data clients"""
        has_credentials = (api_key and api_secret and api_key != 'your-paper-api-key-here')
        
        if has_credentials:
            self.stock_client = StockHistoricalDataClient(api_key, api_secret)
            self.option_client = OptionHistoricalDataClient(api_key, api_secret)
            self.news_client = NewsClient(api_key, api_secret)
        else:
            self.stock_client = None
            self.option_client = None
            self.news_client = None
        
        # Crypto client doesn't require authentication
        self.crypto_client = CryptoHistoricalDataClient()
    
    # ============ STOCK DATA ============
    
    def get_stock_bars(
        self,
        symbols: List[str],
        start: datetime,
        end: Optional[datetime] = None,
        timeframe: TimeFrame = TimeFrame.Day
    ) -> pd.DataFrame:
        """Get historical stock bars (OHLCV data)"""
        if not self.stock_client:
            raise ValueError("Stock data requires API credentials")
        
        request = StockBarsRequest(
            symbol_or_symbols=symbols,
            timeframe=timeframe,
            start=start,
            end=end
        )
        bars = self.stock_client.get_stock_bars(request)
        return bars.df if hasattr(bars, 'df') else pd.DataFrame()
    
    def get_stock_quotes(self, symbols: List[str], start: datetime, end: Optional[datetime] = None) -> pd.DataFrame:
        """Get historical stock quotes (bid/ask data)"""
        if not self.stock_client:
            raise ValueError("Stock data requires API credentials")
        
        request = StockQuotesRequest(symbol_or_symbols=symbols, start=start, end=end)
        quotes = self.stock_client.get_stock_quotes(request)
        return quotes.df if hasattr(quotes, 'df') else pd.DataFrame()
    
    def get_stock_trades(self, symbols: List[str], start: datetime, end: Optional[datetime] = None) -> pd.DataFrame:
        """Get historical stock trades"""
        if not self.stock_client:
            raise ValueError("Stock data requires API credentials")
        
        request = StockTradesRequest(symbol_or_symbols=symbols, start=start, end=end)
        trades = self.stock_client.get_stock_trades(request)
        return trades.df if hasattr(trades, 'df') else pd.DataFrame()
    
    # ============ CRYPTO DATA ============
    
    def get_crypto_bars(
        self,
        symbols: List[str],
        start: datetime,
        end: Optional[datetime] = None,
        timeframe: TimeFrame = TimeFrame.Day
    ) -> pd.DataFrame:
        """Get historical crypto bars (OHLCV data)"""
        request = CryptoBarsRequest(
            symbol_or_symbols=symbols,
            timeframe=timeframe,
            start=start,
            end=end
        )
        bars = self.crypto_client.get_crypto_bars(request)
        return bars.df if hasattr(bars, 'df') else pd.DataFrame()
    
    def get_crypto_quotes(self, symbols: List[str], start: datetime, end: Optional[datetime] = None) -> pd.DataFrame:
        """Get historical crypto quotes"""
        request = CryptoQuoteRequest(symbol_or_symbols=symbols, start=start, end=end)
        quotes = self.crypto_client.get_crypto_quotes(request)
        return quotes.df if hasattr(quotes, 'df') else pd.DataFrame()
    
    def get_crypto_trades(self, symbols: List[str], start: datetime, end: Optional[datetime] = None) -> pd.DataFrame:
        """Get historical crypto trades"""
        request = CryptoTradesRequest(symbol_or_symbols=symbols, start=start, end=end)
        trades = self.crypto_client.get_crypto_trades(request)
        return trades.df if hasattr(trades, 'df') else pd.DataFrame()
    
    # ============ OPTIONS DATA ============
    
    def get_option_bars(
        self,
        symbols: List[str],
        start: datetime,
        end: Optional[datetime] = None,
        timeframe: TimeFrame = TimeFrame.Day
    ) -> pd.DataFrame:
        """Get historical option bars (OHLCV data)"""
        if not self.option_client:
            raise ValueError("Option data requires API credentials")
        
        request = OptionBarsRequest(
            symbol_or_symbols=symbols,
            timeframe=timeframe,
            start=start,
            end=end
        )
        bars = self.option_client.get_option_bars(request)
        return bars.df if hasattr(bars, 'df') else pd.DataFrame()
    
    def get_option_trades(self, symbols: List[str], start: datetime, end: Optional[datetime] = None) -> pd.DataFrame:
        """Get historical option trades"""
        if not self.option_client:
            raise ValueError("Option data requires API credentials")
        
        request = OptionTradesRequest(symbol_or_symbols=symbols, start=start, end=end)
        trades = self.option_client.get_option_trades(request)
        return trades.df if hasattr(trades, 'df') else pd.DataFrame()
    
    def get_option_chain(self, underlying_symbol: str) -> dict:
        """Get option chain for underlying symbol"""
        if not self.option_client:
            raise ValueError("Option data requires API credentials")
        
        return self.option_client.get_option_chain(underlying_symbol)
    
    def get_latest_option_quote(self, symbols: List[str]) -> dict:
        """Get latest option quotes"""
        if not self.option_client:
            raise ValueError("Option data requires API credentials")
            
        return self.option_client.get_option_latest_quote(symbols)
    
    def get_latest_option_trade(self, symbols: List[str]) -> dict:
        """Get latest option trades"""
        if not self.option_client:
            raise ValueError("Option data requires API credentials")
            
        return self.option_client.get_option_latest_trade(symbols)
    
    # ============ NEWS DATA ============
    
    def get_news(
        self,
        symbols: Optional[List[str]] = None,
        start: Optional[datetime] = None,
        end: Optional[datetime] = None,
        limit: int = 50
    ) -> pd.DataFrame:
        """Get news articles"""
        if not self.news_client:
            raise ValueError("News data requires API credentials")
        
        request = NewsRequest(
            symbols=','.join(symbols) if symbols else None,
            start=start,
            end=end,
            limit=limit
        )
        news = self.news_client.get_news(request)
        return news.df if hasattr(news, 'df') else pd.DataFrame()