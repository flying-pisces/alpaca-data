"""
Alpaca API Configuration
Load API credentials from environment variables
"""

import os
from dotenv import load_dotenv

# Load environment variables from .env file
load_dotenv()

# API Credentials
API_KEY = os.getenv('ALPACA_API_KEY', 'your-paper-api-key-here')
API_SECRET = os.getenv('ALPACA_API_SECRET', 'your-paper-api-secret-here')

# Set to False for live trading (be careful!)
PAPER = True

# WebSocket URLs for real-time streaming
WEBSOCKET_URLS = {
    'crypto': 'wss://stream.data.alpaca.markets/v1beta3/crypto/us',
    'stock': 'wss://stream.data.alpaca.markets/v2/iex',
    'news': 'wss://stream.data.alpaca.markets/v1beta1/news',
    'option': 'wss://stream.data.alpaca.markets/v1beta1/option'
}