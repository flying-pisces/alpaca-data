"""
Real-time WebSocket Streaming for Market Data
Direct WebSocket connections for real-time data streaming
"""

import json
import websocket
import threading
import time
from datetime import datetime
from typing import List, Optional, Callable
from ..config.credentials import API_KEY, API_SECRET, WEBSOCKET_URLS


class RealtimeStreamer:
    """Real-time market data streamer using direct WebSocket connections"""
    
    def __init__(self, api_key: str = API_KEY, api_secret: str = API_SECRET):
        """Initialize with API credentials"""
        self.api_key = api_key
        self.api_secret = api_secret
        
        # WebSocket state
        self.ws = None
        self.is_connected = False
        self.is_ready = False
        self.data_count = 0
        self.latest_prices = {}
        
        # Data handlers
        self.data_handlers = {
            't': self._default_trade_handler,
            'q': self._default_quote_handler, 
            'b': self._default_bar_handler
        }
    
    def connect(self, stream_type: str) -> bool:
        """Connect to WebSocket stream (crypto/stock/news/option)"""
        if stream_type not in WEBSOCKET_URLS:
            print(f"❌ Unknown stream type: {stream_type}")
            return False
        
        try:
            print(f"🔌 Connecting to {stream_type} WebSocket...")
            
            headers = [
                f'APCA-API-KEY-ID: {self.api_key}',
                f'APCA-API-SECRET-KEY: {self.api_secret}'
            ]
            
            self.ws = websocket.WebSocketApp(
                WEBSOCKET_URLS[stream_type],
                header=headers,
                on_open=self._on_open,
                on_message=self._on_message,
                on_error=self._on_error,
                on_close=self._on_close
            )
            
            # Run in separate thread
            self.ws_thread = threading.Thread(target=self.ws.run_forever)
            self.ws_thread.daemon = True
            self.ws_thread.start()
            
            # Wait for connection
            timeout = 10
            start_time = time.time()
            while not self.is_ready and time.time() - start_time < timeout:
                time.sleep(0.1)
            
            if self.is_ready:
                print(f"✅ Connected to {stream_type} stream")
                return True
            else:
                print(f"❌ {stream_type} connection timeout")
                return False
                
        except Exception as e:
            print(f"❌ {stream_type} connection error: {e}")
            return False
    
    def subscribe(self, symbols: List[str], data_types: List[str] = None) -> bool:
        """Subscribe to symbols for specified data types"""
        if not self.is_ready:
            print("❌ Not connected to WebSocket")
            return False
        
        if data_types is None:
            data_types = ["trades", "quotes", "bars"]
        
        subscribe_msg = {"action": "subscribe"}
        for data_type in data_types:
            subscribe_msg[data_type] = symbols
        
        try:
            self.ws.send(json.dumps(subscribe_msg))
            print(f"📡 Subscribed to {', '.join(symbols)} for {', '.join(data_types)}")
            return True
        except Exception as e:
            print(f"❌ Subscription error: {e}")
            return False
    
    def stream(self, symbols: List[str], duration: int = 30, data_types: List[str] = None) -> dict:
        """Stream data for specified duration and return latest prices"""
        print(f"⏰ Streaming for {duration} seconds...")
        print("Press Ctrl+C to stop early\n")
        
        try:
            time.sleep(duration)
        except KeyboardInterrupt:
            print("\n⚠️ Interrupted by user")
        
        return self.latest_prices.copy()
    
    def disconnect(self):
        """Disconnect from WebSocket"""
        if self.ws:
            print("🔌 Disconnecting...")
            self.ws.close()
            self.is_connected = False
            self.is_ready = False
    
    def set_data_handler(self, msg_type: str, handler: Callable):
        """Set custom data handler for message type (t/q/b)"""
        self.data_handlers[msg_type] = handler
    
    # ============ WebSocket Event Handlers ============
    
    def _on_open(self, ws):
        """Handle WebSocket connection open"""
        print("🔗 WebSocket connected")
        self.is_connected = True
    
    def _on_message(self, ws, message):
        """Handle incoming WebSocket messages"""
        try:
            data = json.loads(message)
            
            if isinstance(data, list):
                for item in data:
                    self._process_data(item)
            else:
                self._process_data(data)
                
        except json.JSONDecodeError:
            pass
        except Exception as e:
            print(f"❌ Message processing error: {e}")
    
    def _on_error(self, ws, error):
        """Handle WebSocket errors"""
        if "Already authenticated" not in str(error):
            print(f"❌ WebSocket error: {error}")
    
    def _on_close(self, ws, close_status_code, close_msg):
        """Handle WebSocket close"""
        print(f"🔌 WebSocket closed: {close_status_code}")
        self.is_connected = False
        self.is_ready = False
    
    def _process_data(self, data):
        """Process individual data messages"""
        if 'T' not in data:
            return
        
        msg_type = data['T']
        
        # Handle connection messages
        if msg_type == "success":
            if data.get("msg") == "connected":
                print("✅ Connected to stream")
            elif data.get("msg") == "authenticated":
                print("✅ Authenticated")
                self.is_ready = True
        
        elif msg_type == "subscription":
            subscribed_items = []
            for key, value in data.items():
                if key != 'T' and isinstance(value, list) and len(value) > 0:
                    subscribed_items.append(f"{key}: {value}")
            if subscribed_items:
                print(f"✅ Subscription confirmed: {', '.join(subscribed_items)}")
        
        elif msg_type == "error":
            error_msg = str(data.get("msg", ""))
            if "already authenticated" not in error_msg.lower():
                print(f"❌ API Error: {error_msg}")
        
        # Process market data
        elif msg_type in self.data_handlers:
            self.data_handlers[msg_type](data)
    
    # ============ Default Data Handlers ============
    
    def _default_trade_handler(self, data):
        """Default trade data handler"""
        if 'S' in data and 'p' in data:
            symbol = data['S']
            price = float(data['p'])
            size = float(data.get('s', 0))
            
            self.latest_prices[symbol] = price
            self.data_count += 1
            
            timestamp = datetime.now().strftime("%H:%M:%S")
            print(f"[{timestamp}] 📈 {symbol} TRADE: ${price:,.2f} | Size: {size:.4f}")
    
    def _default_quote_handler(self, data):
        """Default quote data handler"""
        if 'S' in data and 'bp' in data and 'ap' in data:
            symbol = data['S']
            bid = float(data['bp'])
            ask = float(data['ap'])
            
            if bid > 0 and ask > 0:
                mid_price = (bid + ask) / 2
                spread = ask - bid
                spread_pct = (spread / mid_price * 100) if mid_price > 0 else 0
                
                self.latest_prices[symbol] = mid_price
                self.data_count += 1
                
                timestamp = datetime.now().strftime("%H:%M:%S")
                print(f"[{timestamp}] 📊 {symbol} QUOTE: ${bid:,.2f} / ${ask:,.2f} | Spread: {spread_pct:.3f}%")
    
    def _default_bar_handler(self, data):
        """Default bar data handler"""
        if 'S' in data and 'c' in data:
            symbol = data['S']
            open_price = float(data.get('o', 0))
            high = float(data.get('h', 0))
            low = float(data.get('l', 0))
            close = float(data.get('c', 0))
            volume = float(data.get('v', 0))
            
            self.latest_prices[symbol] = close
            self.data_count += 1
            
            timestamp = datetime.now().strftime("%H:%M:%S")
            print(f"[{timestamp}] 📊 {symbol} BAR: O:${open_price:,.2f} H:${high:,.2f} L:${low:,.2f} C:${close:,.2f} | Vol: {volume:,.0f}")
    
    def get_summary(self):
        """Print streaming summary"""
        print("\n" + "="*50)
        print("📊 STREAMING SUMMARY")
        print("="*50)
        print(f"Total updates: {self.data_count}")
        print(f"Symbols tracked: {len(self.latest_prices)}")
        
        if self.latest_prices:
            print("\n💰 Latest Prices:")
            for symbol, price in self.latest_prices.items():
                print(f"  {symbol}: ${price:,.2f}")


# ============ Convenience Functions ============

def stream_crypto(symbols: List[str] = None, duration: int = 30) -> dict:
    """Quick crypto streaming function"""
    if symbols is None:
        symbols = ["BTC/USD", "ETH/USD"]
    
    streamer = RealtimeStreamer()
    if streamer.connect("crypto"):
        if streamer.subscribe(symbols):
            prices = streamer.stream(symbols, duration)
            streamer.disconnect()
            streamer.get_summary()
            return prices
    return {}


def stream_stocks(symbols: List[str] = None, duration: int = 30) -> dict:
    """Quick stock streaming function"""
    if symbols is None:
        symbols = ["AAPL", "MSFT"]
    
    streamer = RealtimeStreamer()
    if streamer.connect("stock"):
        if streamer.subscribe(symbols):
            prices = streamer.stream(symbols, duration)
            streamer.disconnect()
            streamer.get_summary()
            return prices
    return {}


def stream_news(duration: int = 30) -> dict:
    """Quick news streaming function"""
    streamer = RealtimeStreamer()
    if streamer.connect("news"):
        if streamer.subscribe(["*"], ["news"]):
            prices = streamer.stream(["*"], duration)
            streamer.disconnect()
            streamer.get_summary()
            return prices
    return {}