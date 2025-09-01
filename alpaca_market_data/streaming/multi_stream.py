"""
Multi-Stream WebSocket Manager
Simultaneously streams data from multiple Alpaca WebSocket endpoints
Intelligent market hours detection and persistent streaming for crypto/news
"""

import asyncio
import json
import threading
import time
import websocket
from datetime import datetime
from typing import Dict, List, Optional, Set
from concurrent.futures import ThreadPoolExecutor
from ..config.credentials import API_KEY, API_SECRET, WEBSOCKET_URLS
from ..config.market_hours import market_hours


class MultiStreamManager:
    """Manages multiple simultaneous WebSocket connections"""
    
    def __init__(self, api_key: str = API_KEY, api_secret: str = API_SECRET):
        """Initialize multi-stream manager"""
        self.api_key = api_key
        self.api_secret = api_secret
        
        # Stream states
        self.streams = {}
        self.connections = {}
        self.is_running = False
        self.data_received = {}
        self.total_data_count = 0
        
        # Data storage
        self.latest_prices = {}
        self.all_data = []
        
        # Threading
        self.executor = ThreadPoolExecutor(max_workers=4)
        self.stop_event = threading.Event()
    
    def start_intelligent_streaming(
        self, 
        stock_symbols: List[str] = None,
        option_symbols: List[str] = None, 
        crypto_symbols: List[str] = None,
        news_symbols: List[str] = None
    ):
        """
        Start intelligent streaming based on market hours
        - During market hours: Stream all 4 markets simultaneously
        - Outside market hours: Stream only crypto and news until data received
        """
        print("🚀 STARTING INTELLIGENT MULTI-STREAM")
        print("="*60)
        
        # Check market status
        market_status = market_hours.get_market_status()
        market_hours.print_market_status()
        
        available_streams = market_status['available_streams']
        
        # Set default symbols
        if stock_symbols is None:
            stock_symbols = ["AAPL", "MSFT", "GOOGL"]
        if option_symbols is None:
            option_symbols = ["AAPL250117C00230000"]  # AAPL option example
        if crypto_symbols is None:
            crypto_symbols = ["BTC/USD", "ETH/USD", "DOGE/USD"]
        if news_symbols is None:
            news_symbols = ["*"]  # All news
        
        # Configure streams based on availability
        streams_to_start = []
        
        if available_streams['crypto']:
            streams_to_start.append(('crypto', crypto_symbols))
            print(f"✅ Crypto streaming: {', '.join(crypto_symbols)}")
        
        if available_streams['news']:
            streams_to_start.append(('news', news_symbols))
            print(f"✅ News streaming: {', '.join(news_symbols)}")
        
        if available_streams['stocks']:
            streams_to_start.append(('stock', stock_symbols))
            print(f"✅ Stock streaming: {', '.join(stock_symbols)}")
        else:
            print(f"❌ Stock streaming unavailable (market closed)")
        
        if available_streams['options']:
            streams_to_start.append(('option', option_symbols))
            print(f"✅ Option streaming: {', '.join(option_symbols)}")
        else:
            print(f"❌ Option streaming unavailable (market closed)")
        
        if not streams_to_start:
            print("❌ No streams available")
            return
        
        print(f"\n📡 Starting {len(streams_to_start)} simultaneous streams...")
        print("🛑 Press Ctrl+C to stop all streams")
        print("💡 Crypto/News will stream until data received")
        if market_status['is_market_open']:
            print("💡 Stock/Options will stream until data received")
        print()
        
        # Start all streams simultaneously
        self.is_running = True
        
        try:
            # Start streams in parallel
            futures = []
            for stream_type, symbols in streams_to_start:
                future = self.executor.submit(self._run_single_stream, stream_type, symbols)
                futures.append(future)
            
            # Wait for user interrupt or completion
            try:
                while self.is_running and not self.stop_event.is_set():
                    time.sleep(0.5)
                    
                    # Check if we've received data from persistent streams
                    if self._should_continue_streaming():
                        continue
                    else:
                        print("\n🎯 Data received from all active streams!")
                        break
            
            except KeyboardInterrupt:
                print("\n\n⚠️  User interrupted - stopping all streams...")
            
        finally:
            self.stop_all_streams()
            self.print_final_summary()
    
    def _run_single_stream(self, stream_type: str, symbols: List[str]):
        """Run a single WebSocket stream"""
        try:
            print(f"🔌 Connecting to {stream_type} WebSocket...")
            
            # Create WebSocket connection
            headers = [
                f'APCA-API-KEY-ID: {self.api_key}',
                f'APCA-API-SECRET-KEY: {self.api_secret}'
            ]
            
            # Create connection info
            connection_info = {
                'stream_type': stream_type,
                'symbols': symbols,
                'ws': None,
                'thread': None,
                'is_ready': False,
                'data_count': 0
            }
            
            def on_open(ws):
                print(f"✅ {stream_type.capitalize()} WebSocket connected")
                connection_info['is_ready'] = False
            
            def on_message(ws, message):
                try:
                    data = json.loads(message)
                    if isinstance(data, list):
                        for item in data:
                            self._process_message(item, stream_type, connection_info)
                    else:
                        self._process_message(data, stream_type, connection_info)
                except Exception as e:
                    pass  # Ignore JSON errors
            
            def on_error(ws, error):
                if "Already authenticated" not in str(error):
                    print(f"❌ {stream_type.capitalize()} WebSocket error: {error}")
            
            def on_close(ws, close_status_code, close_msg):
                print(f"🔌 {stream_type.capitalize()} WebSocket closed")
            
            # Create WebSocket
            ws = websocket.WebSocketApp(
                WEBSOCKET_URLS[stream_type],
                header=headers,
                on_open=on_open,
                on_message=on_message,
                on_error=on_error,
                on_close=on_close
            )
            
            connection_info['ws'] = ws
            self.connections[stream_type] = connection_info
            
            # Run WebSocket in thread
            ws_thread = threading.Thread(target=ws.run_forever)
            ws_thread.daemon = True
            ws_thread.start()
            connection_info['thread'] = ws_thread
            
            # Wait for connection and authentication
            timeout = 10
            start_time = time.time()
            while not connection_info['is_ready'] and time.time() - start_time < timeout:
                time.sleep(0.1)
                if self.stop_event.is_set():
                    return
            
            if connection_info['is_ready']:
                # Subscribe to symbols
                self._subscribe_to_symbols(ws, stream_type, symbols)
                
                # Keep connection alive until stopped
                while self.is_running and not self.stop_event.is_set():
                    time.sleep(1)
            
        except Exception as e:
            print(f"❌ {stream_type.capitalize()} stream error: {e}")
    
    def _process_message(self, data: dict, stream_type: str, connection_info: dict):
        """Process WebSocket message"""
        if 'T' not in data:
            return
        
        msg_type = data['T']
        
        # Handle connection messages
        if msg_type == "success":
            if data.get("msg") == "authenticated":
                print(f"✅ {stream_type.capitalize()} authenticated")
                connection_info['is_ready'] = True
        
        elif msg_type == "subscription":
            print(f"✅ {stream_type.capitalize()} subscription confirmed")
        
        elif msg_type == "error":
            error_msg = str(data.get("msg", ""))
            if "already authenticated" not in error_msg.lower():
                print(f"❌ {stream_type.capitalize()} API Error: {error_msg}")
        
        # Process market data
        elif msg_type in ['t', 'q', 'b', 'n']:  # trades, quotes, bars, news
            self._process_market_data(data, msg_type, stream_type, connection_info)
    
    def _process_market_data(self, data: dict, msg_type: str, stream_type: str, connection_info: dict):
        """Process actual market data"""
        connection_info['data_count'] += 1
        self.total_data_count += 1
        
        # Mark that we received data from this stream
        self.data_received[stream_type] = True
        
        timestamp = datetime.now().strftime("%H:%M:%S")
        
        # Process different data types
        if msg_type == 't' and 'S' in data and 'p' in data:  # Trade
            symbol = data['S']
            price = float(data['p'])
            size = float(data.get('s', 0))
            
            self.latest_prices[symbol] = price
            print(f"[{timestamp}] 📈 {stream_type.upper()} {symbol} TRADE: ${price:,.2f} | Size: {size:.4f}")
        
        elif msg_type == 'q' and 'S' in data:  # Quote
            symbol = data['S']
            if 'bp' in data and 'ap' in data:
                bid = float(data['bp'])
                ask = float(data['ap'])
                mid_price = (bid + ask) / 2
                spread_pct = ((ask - bid) / mid_price * 100) if mid_price > 0 else 0
                
                self.latest_prices[symbol] = mid_price
                print(f"[{timestamp}] 📊 {stream_type.upper()} {symbol} QUOTE: ${bid:,.2f} / ${ask:,.2f} | Spread: {spread_pct:.3f}%")
        
        elif msg_type == 'b' and 'S' in data and 'c' in data:  # Bar
            symbol = data['S']
            close = float(data['c'])
            volume = float(data.get('v', 0))
            
            self.latest_prices[symbol] = close
            print(f"[{timestamp}] 📊 {stream_type.upper()} {symbol} BAR: ${close:,.2f} | Vol: {volume:,.0f}")
        
        elif msg_type == 'n':  # News
            headline = data.get('headline', 'No headline')
            symbols = data.get('symbols', [])
            print(f"[{timestamp}] 📰 NEWS: {headline[:80]}... | Symbols: {', '.join(symbols[:3])}")
        
        # Store data
        self.all_data.append({
            'timestamp': timestamp,
            'stream_type': stream_type,
            'msg_type': msg_type,
            'data': data
        })
    
    def _subscribe_to_symbols(self, ws, stream_type: str, symbols: List[str]):
        """Subscribe to symbols for given stream"""
        try:
            if stream_type == 'news':
                subscribe_msg = {
                    "action": "subscribe",
                    "news": symbols
                }
            else:
                subscribe_msg = {
                    "action": "subscribe",
                    "trades": symbols,
                    "quotes": symbols,
                    "bars": symbols
                }
            
            ws.send(json.dumps(subscribe_msg))
            print(f"📡 {stream_type.capitalize()} subscribed to: {', '.join(symbols)}")
        
        except Exception as e:
            print(f"❌ {stream_type.capitalize()} subscription error: {e}")
    
    def _should_continue_streaming(self) -> bool:
        """Determine if streaming should continue based on market hours and data received"""
        market_status = market_hours.get_market_status()
        available_streams = market_status['available_streams']
        
        # Always continue if no data received yet from any available stream
        for stream_type, available in available_streams.items():
            if available and stream_type not in self.data_received:
                return True
        
        return False
    
    def stop_all_streams(self):
        """Stop all WebSocket streams"""
        print("\n🛑 Stopping all streams...")
        self.is_running = False
        self.stop_event.set()
        
        for stream_type, connection in self.connections.items():
            if connection['ws']:
                connection['ws'].close()
        
        self.executor.shutdown(wait=True)
    
    def print_final_summary(self):
        """Print final streaming summary"""
        print("\n" + "="*60)
        print("📊 MULTI-STREAM SUMMARY")
        print("="*60)
        
        print(f"Total data updates: {self.total_data_count}")
        print(f"Active streams: {len(self.connections)}")
        print(f"Symbols tracked: {len(self.latest_prices)}")
        
        # Show data count per stream
        print(f"\n📈 Data per stream:")
        for stream_type, connection in self.connections.items():
            data_count = connection['data_count']
            status = "✅" if stream_type in self.data_received else "❌"
            print(f"  {status} {stream_type.capitalize()}: {data_count} updates")
        
        # Show latest prices
        if self.latest_prices:
            print(f"\n💰 Latest prices:")
            for symbol, price in sorted(self.latest_prices.items()):
                print(f"  {symbol}: ${price:,.2f}")
        
        print(f"\n✅ Multi-stream session completed")


# Convenience functions
def stream_all_markets(
    stock_symbols: List[str] = None,
    option_symbols: List[str] = None,
    crypto_symbols: List[str] = None,
    news_symbols: List[str] = None
):
    """Start intelligent multi-market streaming"""
    manager = MultiStreamManager()
    manager.start_intelligent_streaming(
        stock_symbols=stock_symbols,
        option_symbols=option_symbols, 
        crypto_symbols=crypto_symbols,
        news_symbols=news_symbols
    )
    return manager


def stream_crypto_news_persistent(
    crypto_symbols: List[str] = None,
    news_symbols: List[str] = None
):
    """Stream crypto and news persistently (24/7 available)"""
    if crypto_symbols is None:
        crypto_symbols = ["BTC/USD", "ETH/USD"]
    if news_symbols is None:
        news_symbols = ["*"]
    
    manager = MultiStreamManager()
    manager.start_intelligent_streaming(
        stock_symbols=[],  # No stocks
        option_symbols=[], # No options
        crypto_symbols=crypto_symbols,
        news_symbols=news_symbols
    )
    return manager