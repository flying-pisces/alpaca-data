"""
Enhanced Alpaca Market Data Examples
Demonstrates intelligent multi-streaming with market hours detection
"""

from datetime import datetime, timedelta
from alpaca.data.timeframe import TimeFrame
from alpaca_market_data import (
    HistoricalDataFetcher,
    stream_all_markets,
    stream_crypto_news_persistent,
    get_market_status,
    is_market_open,
    market_hours
)


def demo_market_status():
    """Demonstrate market hours detection"""
    print("🕐 MARKET STATUS DEMO")
    print("="*60)
    
    # Show current market status
    market_hours.print_market_status()
    
    # Get programmatic access
    status = get_market_status()
    print(f"\n📊 Available streams: {list(status['available_streams'].keys())}")
    
    return status


def demo_historical_data_with_options():
    """Demonstrate historical data including enhanced options support"""
    print("\n📚 HISTORICAL DATA WITH OPTIONS DEMO")
    print("="*60)
    
    fetcher = HistoricalDataFetcher()
    end_date = datetime.now()
    start_date = end_date - timedelta(days=7)
    
    # Test crypto (always available)
    print("\n🪙 CRYPTO DATA:")
    try:
        crypto_data = fetcher.get_crypto_bars(
            symbols=["BTC/USD", "ETH/USD"],
            start=start_date,
            timeframe=TimeFrame.Hour
        )
        print(f"✅ Crypto: {len(crypto_data)} bars")
        
        # Show latest prices
        for symbol in ["BTC/USD", "ETH/USD"]:
            if symbol in crypto_data.index.get_level_values('symbol'):
                latest = crypto_data.loc[symbol].iloc[-1]['close']
                print(f"  {symbol}: ${latest:,.2f}")
    except Exception as e:
        print(f"❌ Crypto error: {e}")
    
    # Test options (requires auth and proper symbols)
    print("\n📈 OPTIONS DATA:")
    try:
        # Example option symbols (adjust dates as needed)
        option_symbols = [
            "AAPL250117C00230000",  # AAPL Jan 17, 2025 $230 Call
            "MSFT250117C00450000"   # MSFT Jan 17, 2025 $450 Call
        ]
        
        option_data = fetcher.get_option_bars(
            symbols=option_symbols,
            start=start_date,
            timeframe=TimeFrame.Day
        )
        print(f"✅ Options: {len(option_data)} bars")
        
        # Try to get option chain for AAPL
        try:
            chain = fetcher.get_option_chain("AAPL")
            print(f"✅ AAPL option chain available")
        except Exception as e:
            print(f"ℹ️ Option chain: {e}")
            
    except Exception as e:
        print(f"❌ Options error: {e}")
    
    # Test stocks
    print("\n📊 STOCK DATA:")
    try:
        stock_data = fetcher.get_stock_bars(
            symbols=["AAPL", "MSFT", "GOOGL"],
            start=start_date,
            timeframe=TimeFrame.Day
        )
        print(f"✅ Stocks: {len(stock_data)} bars")
        print("Recent stock data sample:")
        print(stock_data.tail(3))
    except Exception as e:
        print(f"❌ Stock error: {e}")
    
    # Test news
    print("\n📰 NEWS DATA:")
    try:
        news = fetcher.get_news(
            symbols=["AAPL", "MSFT", "GOOGL"],
            start=datetime.now() - timedelta(hours=24),
            limit=5
        )
        print(f"✅ News: {len(news)} articles")
        if not news.empty:
            for idx, row in news.head(3).iterrows():
                headline = row.get('headline', 'No headline')
                print(f"  • {headline[:70]}...")
    except Exception as e:
        print(f"❌ News error: {e}")


def demo_intelligent_streaming():
    """Demonstrate intelligent multi-streaming"""
    print("\n🚀 INTELLIGENT MULTI-STREAMING DEMO")
    print("="*60)
    
    # Check market status first
    status = get_market_status()
    available = status['available_streams']
    
    print("📡 This demo will:")
    if available['stocks'] and available['options']:
        print("  ✅ Stream ALL 4 markets simultaneously (market hours)")
        print("  💡 All streams will run until data is received")
        
        # Stream all markets
        manager = stream_all_markets(
            stock_symbols=["AAPL", "MSFT"],
            option_symbols=["AAPL250117C00230000"], 
            crypto_symbols=["BTC/USD", "ETH/USD"],
            news_symbols=["*"]
        )
        
    else:
        print("  🌙 Stream CRYPTO + NEWS only (outside market hours)")
        print("  💡 Streams will run until data is received from both")
        
        # Stream only crypto and news
        manager = stream_crypto_news_persistent(
            crypto_symbols=["BTC/USD", "ETH/USD", "DOGE/USD"],
            news_symbols=["*"]
        )
    
    return manager


def demo_market_hours_awareness():
    """Demonstrate timezone-aware market hours detection"""
    print("\n🌍 MARKET HOURS AWARENESS DEMO") 
    print("="*60)
    
    # Show detailed market information
    status = get_market_status()
    
    print(f"Current ET time: {status['current_time_et']}")
    print(f"Trading day: {'Yes' if status['is_trading_day'] else 'No'}")
    print(f"Market open: {'Yes' if status['is_market_open'] else 'No'}")
    print(f"Market hours: {status['market_hours']}")
    print(f"Status: {status['message']}")
    
    # Show streaming strategy
    strategy = market_hours.get_streaming_strategy()
    print(f"\n📊 Current streaming strategy:")
    for asset, approach in strategy.items():
        if approach == 'persistent':
            print(f"  ✅ {asset.capitalize()}: Stream until data received")
        else:
            print(f"  ❌ {asset.capitalize()}: Market closed")
    
    # Demonstrate programmatic usage
    print(f"\n💻 Programmatic usage:")
    print(f"  is_market_open() = {is_market_open()}")
    
    if is_market_open():
        print("  → Can stream stocks and options")
    else:
        print("  → Should stream crypto and news only")


def main():
    """Run enhanced examples"""
    print("🚀 ENHANCED ALPACA MARKET DATA EXAMPLES")
    print("="*80)
    
    try:
        # 1. Market status
        status = demo_market_status()
        
        # 2. Historical data with options
        demo_historical_data_with_options()
        
        # 3. Market hours awareness
        demo_market_hours_awareness()
        
        print(f"\n" + "="*80)
        print("🎯 INTELLIGENT STREAMING DEMO")
        print("="*80)
        print("This will start intelligent multi-streaming based on market hours.")
        print("Press Enter to continue or Ctrl+C to skip...")
        
        try:
            input()  # Wait for user
            
            # 4. Intelligent streaming
            demo_intelligent_streaming()
            
        except KeyboardInterrupt:
            print("\n⚠️ Streaming demo skipped")
        
        print(f"\n" + "="*80)
        print("✅ ALL ENHANCED DEMOS COMPLETED")
        print("="*80)
        
        # Show final summary
        print(f"\n📊 Key features demonstrated:")
        print(f"  ✅ Market hours detection with timezone awareness")
        print(f"  ✅ Enhanced options data support") 
        print(f"  ✅ Intelligent streaming (persistent for crypto/news)")
        print(f"  ✅ Simultaneous multi-stream connections")
        print(f"  ✅ Graceful handling of market closed periods")
        
    except Exception as e:
        print(f"\n❌ Demo error: {e}")
        import traceback
        traceback.print_exc()


if __name__ == "__main__":
    main()