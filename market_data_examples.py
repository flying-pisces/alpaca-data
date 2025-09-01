"""
Alpaca Market Data Examples
Clean examples for historical and real-time market data
"""

from datetime import datetime, timedelta
from alpaca.data.timeframe import TimeFrame
from alpaca_market_data import HistoricalDataFetcher, stream_crypto, stream_stocks, stream_news


def test_historical_data():
    """Test historical data fetching"""
    print("="*60)
    print("TESTING HISTORICAL DATA")
    print("="*60)
    
    fetcher = HistoricalDataFetcher()
    end_date = datetime.now()
    start_date = end_date - timedelta(days=30)
    
    # Test crypto data (no auth required)
    print("\n📈 CRYPTO DATA:")
    try:
        crypto_bars = fetcher.get_crypto_bars(
            symbols=["BTC/USD", "ETH/USD"],
            start=start_date,
            timeframe=TimeFrame.Hour
        )
        print(f"✅ Got {len(crypto_bars)} crypto bars")
        if not crypto_bars.empty:
            print(f"Latest BTC/ETH prices from bars:")
            for symbol in ["BTC/USD", "ETH/USD"]:
                if symbol in crypto_bars.index.get_level_values('symbol'):
                    latest = crypto_bars.loc[symbol].iloc[-1]['close']
                    print(f"  {symbol}: ${latest:,.2f}")
    except Exception as e:
        print(f"❌ Crypto error: {e}")
    
    # Test stock data (requires auth)
    print("\n📊 STOCK DATA:")
    try:
        stock_bars = fetcher.get_stock_bars(
            symbols=["AAPL", "MSFT"],
            start=start_date,
            timeframe=TimeFrame.Day
        )
        print(f"✅ Got {len(stock_bars)} stock bars")
        print("Latest AAPL/MSFT data:")
        print(stock_bars.tail(2))
    except Exception as e:
        print(f"❌ Stock error: {e}")
    
    # Test news data (requires auth)
    print("\n📰 NEWS DATA:")
    try:
        news = fetcher.get_news(
            symbols=["AAPL", "TSLA"],
            start=datetime.now() - timedelta(days=1),
            limit=5
        )
        print(f"✅ Got {len(news)} news articles")
        if not news.empty:
            print("Recent headlines:")
            for idx, row in news.head(3).iterrows():
                headline = row.get('headline', 'No headline')
                print(f"  • {headline[:80]}...")
    except Exception as e:
        print(f"❌ News error: {e}")


def test_realtime_streaming():
    """Test real-time streaming"""
    print("\n"+"="*60)
    print("TESTING REAL-TIME STREAMING")
    print("="*60)
    
    print("\n1. Test crypto streaming:")
    try:
        crypto_prices = stream_crypto(["BTC/USD", "ETH/USD"], duration=10)
        if crypto_prices:
            print(f"✅ Crypto streaming successful: {crypto_prices}")
        else:
            print("❌ No crypto data received")
    except Exception as e:
        print(f"❌ Crypto streaming error: {e}")
    
    print("\n2. Test stock streaming:")
    try:
        stock_prices = stream_stocks(["AAPL", "MSFT"], duration=5)
        if stock_prices:
            print(f"✅ Stock streaming successful: {stock_prices}")
        else:
            print("ℹ️ No stock data (markets may be closed)")
    except Exception as e:
        print(f"❌ Stock streaming error: {e}")


def main():
    """Run all tests"""
    print("🚀 ALPACA MARKET DATA TEST SUITE")
    
    # Test historical data
    test_historical_data()
    
    # Test streaming
    test_realtime_streaming()
    
    print("\n" + "="*60)
    print("✅ ALL TESTS COMPLETED")
    print("="*60)


if __name__ == "__main__":
    main()