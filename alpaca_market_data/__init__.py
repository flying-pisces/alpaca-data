"""
Alpaca Market Data Package
Clean, minimal market data fetching for stocks, options, crypto, and news
Enhanced with intelligent multi-streaming and market hours detection
"""

from .historical.data_fetcher import HistoricalDataFetcher
from .streaming.websocket_stream import RealtimeStreamer, stream_crypto, stream_stocks, stream_news
from .streaming.multi_stream import MultiStreamManager, stream_all_markets, stream_crypto_news_persistent
from .config.credentials import API_KEY, API_SECRET
from .config.market_hours import market_hours, get_market_status, is_market_open, get_available_streams

__all__ = [
    # Historical data
    'HistoricalDataFetcher',
    
    # Single streams  
    'RealtimeStreamer', 
    'stream_crypto',
    'stream_stocks',
    'stream_news',
    
    # Multi-streaming
    'MultiStreamManager',
    'stream_all_markets',
    'stream_crypto_news_persistent',
    
    # Market hours
    'market_hours',
    'get_market_status',
    'is_market_open', 
    'get_available_streams',
    
    # Config
    'API_KEY',
    'API_SECRET'
]