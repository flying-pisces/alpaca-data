"""Real-time streaming module"""
from .websocket_stream import RealtimeStreamer, stream_crypto, stream_stocks, stream_news
from .multi_stream import MultiStreamManager, stream_all_markets, stream_crypto_news_persistent