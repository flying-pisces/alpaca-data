# Enhanced Alpaca Market Data

[![GitHub Sponsors](https://img.shields.io/github/sponsors/flying-pisces?style=for-the-badge&logo=github&logoColor=white&color=ea4aaa)](https://github.com/sponsors/flying-pisces)
[![PayPal](https://img.shields.io/badge/PayPal-00457C?style=for-the-badge&logo=paypal&logoColor=white)](https://www.paypal.com/paypalme/yinye0)
[![Ko-Fi](https://img.shields.io/badge/Ko--fi-F16061?style=for-the-badge&logo=ko-fi&logoColor=white)](https://ko-fi.com/flyingpisces)
[![Buy Me A Coffee](https://img.shields.io/badge/Buy%20Me%20A%20Coffee-ffdd00?style=for-the-badge&logo=buy-me-a-coffee&logoColor=black)](https://buymeacoffee.com/chuckyeyina)

Intelligent Python package for fetching market data from Alpaca Markets API with advanced features.

## Features

- **📊 Historical Data**: Stocks, Options, Crypto, News with enhanced options support
- **🚀 Real-time Streaming**: WebSocket connections for live data
- **🧠 Intelligent Multi-Streaming**: Simultaneous connections to all available markets
- **🕐 Market Hours Detection**: Timezone-aware US market hours with automatic stream selection
- **⚡ Persistent Streaming**: Crypto/News stream until data received, graceful market-closed handling
- **🎯 Clean API**: Simple, focused interface with intelligent defaults

## Quick Start

### Installation

1. **Clone the repository:**
```bash
git clone https://github.com/flying-pisces/alpaca-data.git
cd alpaca-data
```

2. **Install dependencies:**
```bash
pip install -r requirements.txt
```

3. **Configure API credentials:**
   - Copy `.env.example` to `.env`
   - Get your API keys from [Alpaca Markets](https://app.alpaca.markets/dashboard/overview)
   - Fill in your credentials:
```bash
cp .env.example .env
# Edit .env with your actual API keys
```

Your `.env` file should look like:
```env
ALPACA_API_KEY=your_actual_api_key_here
ALPACA_API_SECRET=your_actual_api_secret_here
```

## Usage

### 🕐 Market Hours Detection
```python
from alpaca_market_data import get_market_status, is_market_open

# Check if markets are open
if is_market_open():
    print("Markets are open - can stream stocks & options")
else:
    print("Markets closed - streaming crypto & news only")

# Get detailed status
status = get_market_status()
print(f"Current ET time: {status['current_time_et']}")
print(f"Available streams: {status['available_streams']}")
```

### 📊 Enhanced Historical Data
```python
from alpaca_market_data import HistoricalDataFetcher
from alpaca.data.timeframe import TimeFrame
from datetime import datetime, timedelta

fetcher = HistoricalDataFetcher()

# Crypto data (no auth required)
crypto_bars = fetcher.get_crypto_bars(
    symbols=["BTC/USD", "ETH/USD"],
    start=datetime.now() - timedelta(days=7),
    timeframe=TimeFrame.Hour
)

# Enhanced options data (requires API keys)
option_bars = fetcher.get_option_bars(
    symbols=["AAPL250117C00230000"],  # AAPL Jan 17 2025 $230 Call
    start=datetime.now() - timedelta(days=30),
    timeframe=TimeFrame.Day
)

# Get option chain
chain = fetcher.get_option_chain("AAPL")
latest_quotes = fetcher.get_latest_option_quote(["AAPL250117C00230000"])
```

### 🧠 Intelligent Multi-Streaming
```python
from alpaca_market_data import stream_all_markets, stream_crypto_news_persistent

# Intelligent streaming based on market hours
# During market hours: streams all 4 markets simultaneously  
# Outside market hours: streams only crypto + news
manager = stream_all_markets(
    stock_symbols=["AAPL", "MSFT"],
    option_symbols=["AAPL250117C00230000"],
    crypto_symbols=["BTC/USD", "ETH/USD"], 
    news_symbols=["*"]
)

# Crypto + News persistent streaming (24/7)
# Streams until data received from both sources
manager = stream_crypto_news_persistent(
    crypto_symbols=["BTC/USD", "ETH/USD", "DOGE/USD"],
    news_symbols=["*"]
)
```

### ⚡ Legacy Simple Streaming
```python
from alpaca_market_data import stream_crypto, stream_stocks

# Simple crypto streaming (fixed duration)
crypto_prices = stream_crypto(["BTC/USD", "ETH/USD"], duration=30)

# Simple stock streaming (fixed duration)  
stock_prices = stream_stocks(["AAPL", "MSFT"], duration=30)
```

## Quick Test

Run the examples to test functionality:
```bash
# Basic examples
python market_data_examples.py

# Enhanced features with market hours detection
python enhanced_market_data_examples.py
```

## Structure

```
alpaca_market_data/
├── config/
│   ├── credentials.py      # API configuration & WebSocket URLs
│   ├── market_hours.py     # Timezone-aware market hours detection
│   └── __init__.py
├── historical/
│   ├── data_fetcher.py     # Enhanced historical data (stocks/options/crypto/news)
│   └── __init__.py
├── streaming/
│   ├── websocket_stream.py # Single-stream WebSocket connections
│   ├── multi_stream.py     # Intelligent multi-streaming manager
│   └── __init__.py
└── __init__.py
```

## Key Enhancements

### 🧠 Intelligent Streaming
- **Market Hours Aware**: Automatically detects US market hours (9:30 AM - 4:00 PM ET)
- **Timezone Handling**: Proper EDT/EST timezone conversion
- **Holiday Detection**: Recognizes major US market holidays
- **Graceful Degradation**: Outside market hours, only streams crypto + news

### ⚡ Persistent Streaming  
- **Crypto + News**: Streams until actual data is received (not time-limited)
- **All Markets**: During market hours, streams all 4 markets simultaneously
- **User Control**: Always interruptible with Ctrl+C

### 📊 Enhanced Options Support
- **Option Chains**: Get full option chains for underlying symbols
- **Latest Data**: Real-time option quotes and trades
- **Historical Data**: Option bars and trade history
- **Proper Symbols**: Support for standard option symbol format

## Requirements

- Python 3.8+
- Alpaca Markets API account
- API keys (get from https://app.alpaca.markets/dashboard/overview)

## 💖 Support This Project

If you find this project helpful, please consider supporting its development:

### Why Sponsor?

This project provides professional-grade open-source tools that save hours of development time. Your sponsorship helps:

- 🔧 **Maintain the codebase** and add new features
- 📱 **Keep up with modern standards** and compatibility
- 🎨 **Develop new tools** and user interfaces
- 📚 **Create comprehensive documentation** and tutorials
- 🚀 **Support the open-source community**

### Sponsorship Options

#### 🌟 Project Supporter - $4.99/month
- Digital sponsor badge
- Monthly project updates  
- Discord community access

#### 📊 Development Enthusiast - $19.99/month
- Everything in previous tier +
- Priority feature requests
- Early access to new releases

#### 💼 Professional User - $99.99/month
- Everything in previous tiers +
- 1-hour monthly consultation
- Logo placement in README
- Custom feature development

#### 🚀 Enterprise Sponsor - $999.99/month
- Everything in previous tiers +
- Custom integrations
- Priority development support
- White-label licensing options

[Sponsor on GitHub](https://github.com/sponsors/flying-pisces) | [PayPal](https://www.paypal.com/paypalme/yinye0) | [Ko-Fi](https://ko-fi.com/flyingpisces) | [Buy Me A Coffee](https://buymeacoffee.com/chuckyeyina)

---

## License

This project is open source and available under the [MIT License](LICENSE).