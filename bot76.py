#!/usr/bin/env python3
"""
auto_scheduler_spike_ibkr.py - FIXED ORDER PLACEMENT VERSION

FIXED: Order placement logic - bracket orders now properly configured and transmitted
FIXED: Parent-child relationships for bracket orders
FIXED: Market data usage conflicts
FIXED: Order transmission sequencing
FIXED: openOrders() error handling
FIXED: Daily order count reset - now properly resets at the beginning of each scan/trading day
FIXED: Cover trades now use SMART routing instead of default NASDAQ
FIXED: Added 2-second delay between cover trades to prevent rapid fire execution
FIXED: Now only covers positions that have exceeded MAX_HOLD_DAYS, not all positions
"""

import os
import time
import math
import random
import traceback
import requests
import yfinance as yf
import pandas as pd
import json

from io import StringIO
from datetime import datetime, timedelta, time as dt_time
from concurrent.futures import ThreadPoolExecutor, as_completed

from ib_insync import IB, Stock, LimitOrder, StopOrder, MarketOrder, OrderStatus, Trade

# timezone helpers
try:
    from zoneinfo import ZoneInfo
    NY_TZ = ZoneInfo("America/New_York")
    UTC_TZ = ZoneInfo("UTC")
except Exception:
    import pytz
    NY_TZ = pytz.timezone("America/New_York")
    UTC_TZ = pytz.utc

# -----------------------
# ========== USER SCANNER CONFIG ==========
# -----------------------
MIN_PERCENT_GAIN = 100
TIME_PERIOD = "25d"
MIN_VOLUME = 500_000
THREADS = 10
MAX_RETRIES = 5
TICKER_CACHE_FILE = "tickers_cache.csv"
BASE_DELAY = 0.3
MAX_DELAY = 10.0
BATCH_SIZE = 300
COOL_DOWN = 30
CACHE_EXPIRY_DAYS = 1


MAX_HOLD_DAYS = 3
MIN_PRICE = 5.0
MAX_MARKET_CAP = 1_000_000_000
MAX_FLOAT = 100_000_000
EXCLUDED_SECTORS = {"Healthcare", "Biotechnology", "Pharmaceuticals"}

current_delay = BASE_DELAY
session = requests.Session()
session.headers.update({'User-Agent': 'Mozilla/5.0'})

# -----------------------
# ========== IBKR / TRADING CONFIG ==========
# -----------------------
IB_HOST = '127.0.0.1'
IB_PORT = 4002
CLIENT_ID = 962

TRADING_ENABLED = True
MAX_SHARES_PER_ORDER = 2000 #200
MAX_DAILY_ORDERS = 5 #5 # Fixed: Now properly resets daily
LOG_FILE = 'trade_log.csv'

# Trading sizing and behaviour
CASH_PER_TRADE = 20000 #2000
PROFIT_TARGET_PCT = 0.35
MIN_HOLD_DAYS = 1
WAIT_TURN_RED_MINUTES = 2
MAX_CANDIDATES = 15

# ADDED: Crash confirmation parameters
CRASH_CONFIRMATION_PCT = -1.0
CRASH_CHECK_INTERVAL = 30

# Limit offset
LIMIT_OFFSET = 0.03

# -----------------------
# ========== ENHANCED SHORTABLE CHECK CONFIG ==========
# -----------------------
SHORTABLE_CHECK_ENABLED = True
BYPASS_SHORTABLE_FOR = []
MANUAL_SHORTABLE_OVERRIDE = True
SHORTABLE_CHECK_TIMEOUT = 5.0
FALLBACK_TO_ORDER_TEST = False

# -----------------------
# ========== SCHEDULING CONFIG ==========
# -----------------------
NY_MARKET_OPEN = dt_time(hour=9, minute=30, second=0)
NY_MARKET_CLOSE = dt_time(hour=16, minute=0, second=0)
TRADING_INTERVAL = 300
TEST_NOW = False

# -----------------------
# ========== STATE PERSISTENCE CONFIG ==========
# -----------------------
STATE_FILE = "bot_state.json"
ORDERS_FILE = "active_orders.json"

# -----------------------
# ========== STATE MANAGEMENT ==========
# -----------------------
class BotState:
    def __init__(self):
        self.state_file = STATE_FILE
        self.orders_file = ORDERS_FILE
        self.current_state = {
            "last_scan_date": None,
            "last_trading_day": None, 
            "current_watchlist": [],
            "active_trades": [],
            "daily_order_count": 0,
            "last_trade_date": None,
            "ib_connected": False,
            "last_connection_attempt": None,
            "shortable_failures": {}
        }
        self.load_state()
    
    def load_state(self):
        try:
            if os.path.exists(self.state_file):
                with open(self.state_file, 'r') as f:
                    loaded_state = json.load(f)
                    self.current_state.update(loaded_state)
                print("✅ Loaded previous bot state")
                print(f"   - Active trades: {len(self.current_state['active_trades'])}")
                print(f"   - Daily orders: {self.current_state['daily_order_count']}")
                print(f"   - Last scan: {self.current_state['last_scan_date']}")
        except Exception as e:
            print(f"❌ Error loading state: {e}")
    
    def save_state(self):
        try:
            with open(self.state_file, 'w') as f:
                json.dump(self.current_state, f, indent=2)
        except Exception as e:
            print(f"❌ Error saving state: {e}")
    
    def update_watchlist(self, watchlist):
        self.current_state["current_watchlist"] = watchlist
        self.save_state()
    
    def add_active_trade(self, symbol, order_id, qty, entry_price, take_price, stop_price):
        trade = {
            "symbol": symbol,
            "order_id": order_id,
            "qty": qty,
            "entry_price": entry_price,
            "take_price": take_price,
            "stop_price": stop_price,
            "timestamp": datetime.now().isoformat(),
            "entry_time": datetime.now().isoformat(),  # ADDED: Explicit entry time field
            "status": "active"
        }
        self.current_state["active_trades"] = [t for t in self.current_state["active_trades"] if t["symbol"] != symbol]
        self.current_state["active_trades"].append(trade)
        self.save_state()
    
    def update_trade_status(self, symbol, status):
        for trade in self.current_state["active_trades"]:
            if trade["symbol"] == symbol:
                trade["status"] = status
                trade["exit_time"] = datetime.now().isoformat()
                self.save_state()
                break
    
    def get_active_trades(self):
        return [t for t in self.current_state["active_trades"] if t["status"] == "active"]
    
    def reset_daily_counts_if_new_day(self):
        today = datetime.now().date().isoformat()
        if self.current_state["last_trade_date"] != today:
            self.current_state["daily_order_count"] = 0
            self.current_state["last_trade_date"] = today
            self.save_state()
    
    def increment_order_count(self):
        self.current_state["daily_order_count"] += 1
        self.save_state()
    
    def can_trade_today(self):
        return self.current_state["daily_order_count"] < MAX_DAILY_ORDERS
    
    def record_shortable_failure(self, symbol):
        if "shortable_failures" not in self.current_state:
            self.current_state["shortable_failures"] = {}
        
        if symbol not in self.current_state["shortable_failures"]:
            self.current_state["shortable_failures"][symbol] = 0
        
        self.current_state["shortable_failures"][symbol] += 1
        self.save_state()
    
    def get_shortable_failure_count(self, symbol):
        if "shortable_failures" not in self.current_state:
            return 0
        return self.current_state["shortable_failures"].get(symbol, 0)
    
    def reset_daily_orders(self):
        """NEW: Reset daily order count to 0 - called at the beginning of each scan"""
        print(f"🔄 Resetting daily order count from {self.current_state['daily_order_count']} to 0")
        self.current_state["daily_order_count"] = 0
        self.save_state()
        print(f"✅ Daily order count reset to {self.current_state['daily_order_count']}")

bot_state = BotState()

# -----------------------
# ========== UTILITIES ==========
# -----------------------
def should_refresh_cache(filepath):
    if not os.path.exists(filepath):
        return True
    mod_time = datetime.fromtimestamp(os.path.getmtime(filepath))
    return datetime.now() - mod_time > timedelta(days=CACHE_EXPIRY_DAYS)

def fetch_with_retries(url, max_retries=MAX_RETRIES, timeout=10):
    for attempt in range(max_retries):
        try:
            response = session.get(url, timeout=timeout)
            response.raise_for_status()
            return response
        except requests.exceptions.RequestException as e:
            wait = min((2 ** attempt) + random.random(), 10)
            print(f"⚠️ Retry {attempt+1}/{max_retries} failed for {url}: {e} - waiting {wait:.1f}s")
            time.sleep(wait)
    raise Exception(f"❌ Failed after {max_retries} retries for {url}")

def get_with_retry(func, desc="data", ticker=""):
    global current_delay
    for attempt in range(MAX_RETRIES):
        try:
            result = func()
            if result is not None and (not isinstance(result, pd.DataFrame) or not result.empty):
                current_delay = max(BASE_DELAY, current_delay * 0.9)
                return result
            wait = min((2 ** attempt) + random.random(), MAX_DELAY)
            print(f"⚠️ Empty {desc} for {ticker}, attempt {attempt+1}, waiting {wait:.1f}s")
            time.sleep(wait)
        except Exception as e:
            if "Too Many Requests" in str(e):
                current_delay = min(current_delay * 1.5, MAX_DELAY)
                wait = min((2 ** attempt) + random.random(), current_delay)
                print(f"⚠️ Rate limited getting {desc} for {ticker}, attempt {attempt+1}, waiting {wait:.2f}s")
                time.sleep(wait)
            else:
                print(f"⚠️ Error getting {desc} for {ticker}: {e}")
                time.sleep(1)
    try:
        return func()
    except Exception:
        return None

# -----------------------
# ========== TICKER FETCHING ==========
# -----------------------
def fetch_all_us_tickers():
    if not should_refresh_cache(TICKER_CACHE_FILE):
        df = pd.read_csv(TICKER_CACHE_FILE)
        return df['Symbol'].dropna().unique().tolist()

    print("🔄 Fetching fresh tickers...")
    tickers = set()
    sources = [
        ("NASDAQ", "https://www.nasdaqtrader.com/dynamic/SymDir/nasdaqlisted.txt", 'Symbol'),
        ("Other", "https://www.nasdaqtrader.com/dynamic/SymDir/otherlisted.txt", 'ACT Symbol')
    ]

    for exchange, url, col in sources:
        try:
            res = fetch_with_retries(url)
            df = pd.read_csv(StringIO(res.text), sep='|')
            df = df[df['Test Issue'] == 'N']
            new_tickers = df[col].dropna().astype(str).str.strip().tolist()
            tickers.update(new_tickers)
            print(f"✅ Loaded {len(new_tickers)} tickers from {exchange}")
        except Exception as e:
            print(f"❌ Failed to fetch {exchange} tickers: {e}")
            continue

    tickers = sorted(list(tickers))
    pd.DataFrame(tickers, columns=["Symbol"]).to_csv(TICKER_CACHE_FILE, index=False)
    return tickers

# -----------------------
# ========== TICKER ANALYSIS ==========
# -----------------------
def analyze_ticker(ticker):
    global current_delay
    try:
        time.sleep(current_delay)
        ticker_obj = yf.Ticker(ticker)

        data = get_with_retry(lambda: ticker_obj.history(period=TIME_PERIOD, auto_adjust=True), "history", ticker)
        if data is None or data.empty or len(data) < 3:
            return "bad"

        if isinstance(data.columns, pd.MultiIndex):
            try:
                data = data.xs(ticker.upper(), axis=1, level=1, drop_level=True)
            except (KeyError, TypeError):
                data.columns = data.columns.droplevel(1)

        required_cols = {'Close', 'Low', 'High', 'Volume'}
        if not required_cols.issubset(data.columns):
            return "bad"

        closes = data['Close'].astype(float)
        lows = data['Low'].astype(float)
        highs = data['High'].astype(float)
        volumes = data['Volume'].astype(float)

        if (closes.nunique() < 3 or lows.nunique() < 3 or 
            highs.nunique() < 3 or volumes.mean() < MIN_VOLUME):
            return "bad"

        min_price = lows.min()
        max_price = highs.max()
        current_price = closes.iloc[-1]

        if (min_price <= 0 or current_price <= 0 or 
            current_price < MIN_PRICE or math.isnan(current_price)):
            return "bad"

        info = get_with_retry(lambda: ticker_obj.info, "info", ticker)
        if not info:
            return "bad"

        market_cap = info.get('marketCap', float('inf'))
        float_shares = info.get('floatShares', float('inf'))
        sector = info.get('sector', '')

        if (market_cap > MAX_MARKET_CAP or float_shares > MAX_FLOAT or sector in EXCLUDED_SECTORS):
            return "bad"

        percent_gain = ((max_price - min_price) / min_price) * 100
        recent_volume = volumes.tail(10).mean()

        if round(current_price, 2) == 4.46 and percent_gain > 1000:
            return "bad"

        week_change = day_change = None
        if len(closes) >= 6 and closes.iloc[-6] > 0:
            week_change = ((current_price - closes.iloc[-6]) / closes.iloc[-6]) * 100
        if len(closes) >= 2 and closes.iloc[-2] > 0:
            day_change = ((current_price - closes.iloc[-2]) / closes.iloc[-2]) * 100

        spike_date = highs.idxmax()
        spike_date_str = spike_date.strftime('%Y-%m-%d') if hasattr(spike_date, 'strftime') else str(spike_date)
        
        try:
            spike_date_obj = datetime.strptime(spike_date_str, '%Y-%m-%d')
        except (ValueError, TypeError):
            spike_date_obj = datetime.min

        if percent_gain >= MIN_PERCENT_GAIN:
            return {
                "Ticker": ticker,
                "MinPrice": round(min_price, 2),
                "MaxPrice": round(max_price, 2),
                "CurrentPrice": round(current_price, 2),
                "PercentGain": round(percent_gain, 2),
                "RecentVolume": int(recent_volume),
                "WeekChange%": round(week_change, 2) if week_change else None,
                "DayChange%": round(day_change, 2) if day_change else None,
                "MarketCap": market_cap,
                "FloatShares": float_shares,
                "Sector": sector,
                "SpikeDate": spike_date_str,
                "SpikeDateObj": spike_date_obj,
                "LastUpdated": datetime.now().strftime('%Y-%m-d %H:%M:%S')
            }

        return None

    except Exception as e:
        print(f"❌ Exception analyzing {ticker}: {str(e)[:200]}")
        return "bad"

# -----------------------
# ========== IBKR / TRADING HELPERS ==========
# -----------------------
ib = IB()

def connect_ib(max_attempts=6):
    delay = 1
    attempts = 0
    while attempts < max_attempts:
        attempts += 1
        try:
            if ib.isConnected():
                bot_state.current_state["ib_connected"] = True
                bot_state.save_state()
                return True
            print(f"Connecting to IB (attempt {attempts})...")
            ib.connect(IB_HOST, IB_PORT, clientId=CLIENT_ID, timeout=15)
            if ib.isConnected():
                print("Connected to IB.")
                bot_state.current_state["ib_connected"] = True
                bot_state.current_state["last_connection_attempt"] = datetime.now().isoformat()
                bot_state.save_state()
                try:
                    ib.reqMarketDataType(4)
                    print("Set market data to DELAYED FROZEN (free)")
                except Exception as e:
                    print(f"Market data type setting warning: {e}")
                return True
        except Exception as e:
            print(f"Connect attempt failed: {e}")
        time.sleep(delay)
        delay = min(delay * 2, 60)
    
    bot_state.current_state["ib_connected"] = False
    bot_state.save_state()
    return ib.isConnected()

def auto_reconnect_and_unfreeze(max_retries=10):
    if ib.isConnected():
        bot_state.current_state["ib_connected"] = True
        bot_state.save_state()
        return True

    print("IB appears disconnected. Attempting auto-reconnect/unfreeze...")
    attempt = 0
    wait = 1
    while attempt < max_retries:
        attempt += 1
        try:
            ib.disconnect()
        except Exception:
            pass
        try:
            ib.connect(IB_HOST, IB_PORT, clientId=CLIENT_ID, timeout=15)
            if ib.isConnected():
                print("Reconnected to IB on attempt", attempt)
                bot_state.current_state["ib_connected"] = True
                bot_state.current_state["last_connection_attempt"] = datetime.now().isoformat()
                bot_state.save_state()
                try:
                    ib.reqMarketDataType(4)
                except Exception as e:
                    print(f"Market data type setting warning: {e}")
                return True
        except Exception as e:
            print("Reconnect attempt failed:", e)
        time.sleep(wait)
        wait = min(wait * 2, 60)
    
    bot_state.current_state["ib_connected"] = False
    bot_state.save_state()
    print("Auto-reconnect attempts exhausted.")
    return False

def log_row(row):
    header = ['timestamp', 'action', 'symbol', 'qty', 'entry_price', 'take_price', 'stop_price', 'note']
    if not os.path.exists(LOG_FILE):
        with open(LOG_FILE, 'w', newline='') as f:
            f.write(",".join(header) + "\n")
    with open(LOG_FILE, 'a', newline='') as f:
        f.write(",".join([str(x) for x in row]) + "\n")

def get_prev_close_and_today_high(symbol):
    try:
        contract = Stock(symbol, 'SMART', 'USD')
        ib.qualifyContracts(contract)

        try:
            bars_1d = ib.reqHistoricalData(
                contract,
                endDateTime='',
                durationStr='2 D',
                barSizeSetting='1 day',
                whatToShow='TRADES',
                useRTH=True,
                formatDate=1,
                timeout=30
            )
        except Exception as e:
            print(f"⚠️ Error getting historical data for {symbol}: {e}")
            return None, None, contract

        prev_close = None
        if bars_1d and len(bars_1d) >= 2:
            prev_close = bars_1d[-2].close
        elif bars_1d and len(bars_1d) == 1:
            prev_close = bars_1d[-1].close
        else:
            print(f"⚠️ No historical data available for {symbol}")
            return None, None, contract

        try:
            bars_1m = ib.reqHistoricalData(
                contract,
                endDateTime='',
                durationStr='1 D',
                barSizeSetting='1 min',
                whatToShow='TRADES',
                useRTH=True,
                formatDate=1,
                timeout=30
            )
        except Exception as e:
            print(f"⚠️ Error getting intraday data for {symbol}: {e}")
            bars_1m = []

        today_high = None
        if bars_1m:
            today_high = max(b.high for b in bars_1m)

        return prev_close, today_high, contract
        
    except Exception as e:
        print(f"❌ Error getting prev close for {symbol}: {e}")
        return None, None, Stock(symbol, 'SMART', 'USD')

# -----------------------
# ========== SIMPLIFIED SHORTABLE CHECKING ==========
# -----------------------
def is_shortable(contract):
    if contract.symbol in BYPASS_SHORTABLE_FOR:
        print(f"✅ {contract.symbol} manually approved for shorting")
        return True
    
    if MANUAL_SHORTABLE_OVERRIDE:
        print(f"⚠️ Shortable check overridden for {contract.symbol} (paper trading)")
        return True
    
    if not SHORTABLE_CHECK_ENABLED:
        print(f"⚠️ Shortable checks disabled - assuming {contract.symbol} is shortable")
        return True
    
    failure_count = bot_state.get_shortable_failure_count(contract.symbol)
    if failure_count >= 3:
        print(f"⚠️ {contract.symbol} has failed shortable check {failure_count} times, skipping")
        return False
    
    print(f"🔍 Simple shortable check for {contract.symbol} (paper trading)...")
    
    try:
        ticker = ib.reqMktData(contract, '', False, False)
        ib.sleep(2)
        
        shortable_attrs = ["shortableShares", "shortable", "availableShortable"]
        for attr in shortable_attrs:
            val = getattr(ticker, attr, None)
            if val is not None:
                try:
                    if isinstance(val, (int, float)) and val > 0:
                        print(f"✅ {contract.symbol} appears shortable via {attr}: {val}")
                        ib.cancelMktData(contract)
                        return True
                    elif isinstance(val, bool) and val:
                        print(f"✅ {contract.symbol} appears shortable via {attr}: {val}")
                        ib.cancelMktData(contract)
                        return True
                except Exception:
                    pass
        
        ib.cancelMktData(contract)
        print(f"⚠️ No shortable data for {contract.symbol}, assuming shortable for paper trading")
        return True
        
    except Exception as e:
        print(f"⚠️ Shortable check failed for {contract.symbol}: {e}")
        return True

# -----------------------
# ========== FIXED ORDER HELPERS ==========
# -----------------------
def limit_price_offset(side, reference_price, offset=LIMIT_OFFSET):
    if reference_price is None or reference_price == 0:
        return None
    if side == 'SELL':
        return round(max(0.01, reference_price - offset), 2)
    else:
        return round(reference_price + offset, 2)

def interactive_confirm(prompt):
    print(f"✅ AUTO-APPROVED: {prompt}")
    return True

def get_current_price_from_ib(contract):
    """
    Get current price from IB with fallback to yfinance
    """
    try:
        # First try IB market data
        ticker = ib.reqMktData(contract, '', False, False)
        ib.sleep(2)
        if ticker.last > 0:
            price = ticker.last
            ib.cancelMktData(contract)
            return price
        ib.cancelMktData(contract)
    except Exception as e:
        print(f"⚠️ IB market data error: {e}")
    
    # Fallback to yfinance
    try:
        ticker_data = yf.Ticker(contract.symbol)
        hist = ticker_data.history(period='1d', interval='1m')
        if not hist.empty:
            return float(hist['Close'].iloc[-1])
    except Exception as e:
        print(f"⚠️ yfinance fallback error: {e}")
    
    return None

def place_short_bracket(contract, qty, entry_type='LMT', take_profit_pct=PROFIT_TARGET_PCT, stop_price=None, note=''):
    """
    FIXED VERSION: Proper bracket order placement with corrected openOrders() handling
    """
    if qty <= 0:
        return None

    bot_state.reset_daily_counts_if_new_day()
    if not bot_state.can_trade_today():
        print(f"❌ Daily order limit reached ({MAX_DAILY_ORDERS}). Skipping {contract.symbol}")
        return None

    print(f"✅ AUTO-APPROVED: Short {contract.symbol} x{qty}")

    if not is_shortable(contract):
        print(f"⚠️ {contract.symbol} appears NOT shortable.")
        log_row([datetime.now().isoformat(), 'SKIP_NOT_SHORTABLE', contract.symbol, qty, '', '', '', note])
        return None

    # Get current price
    current_price = get_current_price_from_ib(contract)
    if current_price is None:
        print(f"❌ Cannot get current price for {contract.symbol}")
        return None
    
    print(f"   Current price: ${current_price:.2f}")
    
    if entry_type == 'LMT':
        entry_price = limit_price_offset('SELL', current_price)
        print(f"   Limit order price: ${entry_price:.2f}")
        
        # Calculate take profit and stop loss
        take_price = round(entry_price * (1.0 - take_profit_pct), 2)
        
        # Use provided stop price or calculate from today's high
        if not stop_price:
            try:
                bars_1m = ib.reqHistoricalData(
                    contract,
                    endDateTime='',
                    durationStr='1 D',
                    barSizeSetting='1 min',
                    whatToShow='TRADES',
                    useRTH=True,
                    formatDate=1,
                    timeout=30
                )
                if bars_1m:
                    today_high = max(b.high for b in bars_1m)
                    stop_price = round(today_high + 0.01, 2)
                    print(f"   Using today's high ${today_high:.2f} for stop loss: ${stop_price:.2f}")
                else:
                    stop_price = round(entry_price * 1.02, 2)
                    print(f"   Using 2% above entry for stop loss: ${stop_price:.2f}")
            except Exception as e:
                stop_price = round(entry_price * 1.02, 2)
                print(f"   Error getting today's high, using 2% above entry: ${stop_price:.2f}")
        
        print(f"   Take profit: ${take_price:.2f}")
        print(f"   Stop loss: ${stop_price:.2f}")
        
        # FIXED: Create bracket orders with correct parent-child relationships
        try:
            # Create the parent order (entry)
            parent = LimitOrder('SELL', qty, entry_price)
            parent.orderId = ib.client.getReqId()
            parent.tif = 'DAY'
            parent.transmit = False  # Don't transmit until children are ready
            
            # Create take profit child
            takeProfit = LimitOrder('BUY', qty, take_price)
            takeProfit.orderId = ib.client.getReqId()
            takeProfit.parentId = parent.orderId
            takeProfit.tif = 'DAY'
            takeProfit.transmit = False
            
            # Create stop loss child (this one transmits the bracket)
            stopLoss = StopOrder('BUY', qty, stop_price)
            stopLoss.orderId = ib.client.getReqId()
            stopLoss.parentId = parent.orderId
            stopLoss.tif = 'DAY'
            stopLoss.transmit = True  # Last child transmits the bracket
            
            print(f"📤 Submitting bracket order for {contract.symbol}...")
            print(f"   Parent Order ID: {parent.orderId}")
            print(f"   Take Profit Order ID: {takeProfit.orderId}")
            print(f"   Stop Loss Order ID: {stopLoss.orderId}")
            
            # Place orders - IMPORTANT: Place in correct sequence
            parent_trade = ib.placeOrder(contract, parent)
            ib.sleep(1)
            
            take_trade = ib.placeOrder(contract, takeProfit)
            ib.sleep(1)
            
            stop_trade = ib.placeOrder(contract, stopLoss)
            ib.sleep(2)  # Give time for order processing
            
            # Check order status
            print(f"📊 Order status check...")
            for trade, order_type in [(parent_trade, "Parent"), (take_trade, "Take Profit"), (stop_trade, "Stop Loss")]:
                if hasattr(trade, 'orderStatus'):
                    status = trade.orderStatus.status
                    print(f"   {order_type}: {status}")
                    if status in ['Cancelled', 'ApiCancelled', 'Inactive']:
                        print(f"❌ {order_type} order was {status}")
                        # Check for rejection messages
                        if hasattr(trade, 'log') and trade.log:
                            for log_entry in trade.log:
                                if hasattr(log_entry, 'message'):
                                    msg = log_entry.message
                                    print(f"   Reason: {msg}")
                                    if 'not available for short sale' in msg or 'short sale' in msg:
                                        bot_state.record_shortable_failure(contract.symbol)
                                        return False
                        return False
            
            # Track successful trade
            bot_state.add_active_trade(contract.symbol, parent.orderId, qty, entry_price, take_price, stop_price)
            bot_state.increment_order_count()
            
            log_row([datetime.now().isoformat(), 'SHORT_OPEN', contract.symbol, qty, entry_price, take_price, stop_price, note])
            print(f"✅ SHORT BRACKET successfully placed for {contract.symbol}")
            
            # Wait and verify orders are active
            ib.sleep(3)
            
            # Get updated order status - FIXED: ib.openOrders() returns Order objects directly
            try:
                orders = ib.openOrders()
                # Get order IDs from the returned Order objects
                order_ids = [order.orderId for order in orders]
                our_order_ids = [parent.orderId, takeProfit.orderId, stopLoss.orderId]
                
                found_orders = [order_id for order_id in our_order_ids if order_id in order_ids]
                if len(found_orders) < 3:
                    print(f"⚠️ Not all orders are in open orders list. Found {len(found_orders)}/3")
                    print(f"   Looking for: {our_order_ids}")
                    print(f"   Found: {found_orders}")
                else:
                    print(f"✅ All 3 orders confirmed in open orders list")
            except Exception as e:
                print(f"⚠️ Error checking open orders: {e}")
                # Don't fail the trade just because we can't check open orders
            
            return True
            
        except Exception as e:
            print(f"❌ Error placing bracket order for {contract.symbol}: {e}")
            traceback.print_exc()
            error_msg = str(e).lower()
            if any(phrase in error_msg for phrase in ['not available for short sale', 'short', 'locate', 'borrow', 'availability']):
                print(f"   Order rejected due to short selling restrictions")
                bot_state.record_shortable_failure(contract.symbol)
            return False
    else:
        raise NotImplementedError("Only 'LMT' entry_type supported in this script.")

def cover_position_limit(contract, qty):
    """Place a limit buy to cover short - FIXED: Now properly uses SMART routing"""
    try:
        # Make sure contract is properly qualified with SMART exchange
        if contract.exchange != 'SMART':
            print(f"⚠️ Contract exchange is {contract.exchange}, re-qualifying with SMART")
            contract = Stock(contract.symbol, 'SMART', 'USD')
            ib.qualifyContracts(contract)
        
        current_price = get_current_price_from_ib(contract)
        if current_price is None:
            print("No price data for cover; placing market buy as fallback.")
            order = MarketOrder('BUY', qty)
            order.orderId = ib.client.getReqId()
            order.tif = 'DAY'
            # IMPORTANT: Explicitly route to SMART
            order.outsideRth = True  # Allow trading outside regular hours
            ib.placeOrder(contract, order)
            bot_state.update_trade_status(contract.symbol, "covered")
            log_row([datetime.now().isoformat(), 'COVER_MARKET', contract.symbol, qty, '', '', '', 'no price data - market order'])
            return True
    except Exception as e:
        print(f"Error getting price for cover: {e}")
        return False
        
    limit_price = limit_price_offset('BUY', current_price)
    
    print(f"✅ AUTO-APPROVED: Cover {qty} {contract.symbol} @ {limit_price} (SMART routing)")
    
    order = LimitOrder('BUY', qty, limit_price)
    order.orderId = ib.client.getReqId()
    order.tif = 'DAY'
    order.outsideRth = True  # Allow trading outside regular hours
    # IMPORTANT: Add routing instruction to ensure SMART routing
    order.algoStrategy = None  # Clear any algo strategy that might override
    order.algoParams = None
    
    try:
        ib.placeOrder(contract, order)
        bot_state.update_trade_status(contract.symbol, "covered")
        log_row([datetime.now().isoformat(), 'COVER_LIMIT', contract.symbol, qty, limit_price, '', '', 'auto-approved cover (SMART)'])
        print(f"✅ Cover order placed for {contract.symbol} with SMART routing")
        return True
    except Exception as e:
        print(f"❌ Error placing cover order for {contract.symbol}: {e}")
        log_row([datetime.now().isoformat(), 'COVER_ERROR', contract.symbol, qty, limit_price, '', '', f'error: {str(e)[:100]}'])
        return False

def monitor_positions_and_orders():
    """
    Enhanced monitoring that tracks both IB positions and our state
    FIXED: Now only covers positions that have exceeded MAX_HOLD_DAYS
    FIXED: Added 2-second delay between cover trades to prevent rapid fire execution
    """
    if not ib.isConnected():
        return
        
    positions = ib.positions()
    current_short_positions = {pos.contract.symbol: abs(pos.position) for pos in positions if pos.position < 0}
    
    active_trades = bot_state.get_active_trades()
    
    # Update state for positions that are no longer active
    for trade in active_trades:
        if trade["symbol"] not in current_short_positions:
            print(f"📋 Position closed for {trade['symbol']} - updating state")
            bot_state.update_trade_status(trade["symbol"], "closed")
    
    # Max hold enforcement - FIXED: Now only covers positions that have exceeded MAX_HOLD_DAYS
    positions_needing_cover = []
    
    for pos in positions:
        contract, position, avgCost = pos.contract, pos.position, pos.avgCost
        if position < 0:
            symbol = contract.symbol
            qty_to_buy = abs(position)
            
            # Find the trade in our state to get entry time
            trade_entry_time = None
            for trade in active_trades:
                if trade["symbol"] == symbol:
                    # Try to get entry_time if it exists, otherwise use timestamp
                    entry_time_str = trade.get("entry_time") or trade.get("timestamp")
                    try:
                        trade_entry_time = datetime.fromisoformat(entry_time_str)
                        break
                    except (ValueError, TypeError):
                        pass
            
            # If we couldn't find it in active trades, try to find it in log file
            if not trade_entry_time:
                try:
                    with open(LOG_FILE, 'r') as f:
                        rows = [r.strip().split(",") for r in f.readlines() if r.strip()]
                    for r in reversed(rows):
                        if len(r) > 1 and r[1] == 'SHORT_OPEN' and r[2] == symbol:
                            try:
                                trade_entry_time = datetime.fromisoformat(r[0])
                                break
                            except (ValueError, TypeError):
                                continue
                except Exception:
                    pass
            
            # Only proceed if we found the entry time
            if trade_entry_time:
                hold_time = datetime.now() - trade_entry_time
                hold_days = hold_time.days
                
                # Debug logging
                print(f"🔍 Checking {symbol}: entered {trade_entry_time.strftime('%Y-%m-%d %H:%M')}, "
                      f"hold time: {hold_days} days {hold_time.seconds//3600} hours")
                
                # Check if hold time exceeds MAX_HOLD_DAYS
                if hold_days >= MAX_HOLD_DAYS:
                    print(f"⏰ Max hold ({MAX_HOLD_DAYS} days) exceeded for {symbol} "
                          f"(held {hold_days} days), will cover {qty_to_buy} shares")
                    positions_needing_cover.append((contract, qty_to_buy))
                else:
                    print(f"📊 {symbol}: Held {hold_days} days, below max hold of {MAX_HOLD_DAYS} days - keeping position")
            else:
                print(f"⚠️ Could not determine entry time for {symbol}, skipping max hold check")
    
    # Process cover trades with 2-second delay between each
    if positions_needing_cover:
        print(f"📊 Processing {len(positions_needing_cover)} positions that exceeded max hold days...")
        for i, (contract, qty_to_buy) in enumerate(positions_needing_cover):
            print(f"🔁 Covering {contract.symbol} ({i+1}/{len(positions_needing_cover)}) - exceeded {MAX_HOLD_DAYS} day max hold")
            cover_position_limit(contract, qty_to_buy)
            log_row([datetime.now().isoformat(), 'CLOSE_MAX_HOLD', contract.symbol, qty_to_buy, '', '', '', 
                    f'forced close after {MAX_HOLD_DAYS} day max hold period'])
            
            # Add 2-second delay between cover trades (except after the last one)
            if i < len(positions_needing_cover) - 1:
                print(f"⏳ Waiting 2 seconds before next cover trade...")
                time.sleep(2)
    else:
        print(f"📊 No positions have exceeded the {MAX_HOLD_DAYS} day max hold period")

# -----------------------
# ========== DECISION LOGIC (flowchart) ==========
# -----------------------
def run_at_open_for_symbol(symbol, qty):
    if not ib.isConnected():
        print("IB not connected; skipping", symbol)
        return
        
    prev_close, today_high, contract = get_prev_close_and_today_high(symbol)
    if prev_close is None:
        print(f"No previous close for {symbol}. Skipping.")
        return

    current_price = get_current_price_from_ib(contract)
    if current_price is None:
        print(f"No current data for {symbol}; skipping.")
        return
        
    print(f"{symbol} prev_close={prev_close:.2f} current={current_price:.2f} today_high={today_high if today_high else 'N/A'}")

    note = f"PDC={prev_close:.2f}"

    if float(current_price) > float(prev_close):
        print(f"{symbol} above PDC; waiting up to {WAIT_TURN_RED_MINUTES} minutes for red or crash confirmation.")
        triggered = False
        trigger_type = ""
        trigger_price = None
        initial_price = float(current_price)
        
        timeout = datetime.now() + timedelta(minutes=WAIT_TURN_RED_MINUTES)
        
        while datetime.now() < timeout and not triggered:
            try:
                current_price = get_current_price_from_ib(contract)
                if current_price is None:
                    time.sleep(CRASH_CHECK_INTERVAL)
                    continue
                
                # Check if it turned red (we need open price for this)
                # For simplicity, we'll check if price dropped significantly
                price_change_pct = ((current_price - initial_price) / initial_price) * 100
                
                # Use yfinance for candle data
                ticker_data = yf.Ticker(symbol)
                hist = ticker_data.history(period='1d', interval='1m')
                if not hist.empty:
                    current_bar = hist.iloc[-1]
                    # Check for red candle
                    if current_bar['Close'] < current_bar['Open']:
                        triggered = True
                        trigger_type = "red_candle"
                        trigger_price = current_price
                        print(f"{symbol}: Triggered by red candle at {trigger_price:.2f}")
                        break
                
                # Check for crash confirmation
                if price_change_pct <= CRASH_CONFIRMATION_PCT:
                    triggered = True
                    trigger_type = "crash_confirmation"
                    trigger_price = current_price
                    print(f"{symbol}: Triggered by crash confirmation ({price_change_pct:.2f}% drop) at {trigger_price:.2f}")
                    break
                
                time.sleep(CRASH_CHECK_INTERVAL)
            except Exception as e:
                print(f"Error checking for red bar or crash for {symbol}: {e}")
                time.sleep(CRASH_CHECK_INTERVAL)

        if not triggered:
            print(f"{symbol}: did not turn red or show crash confirmation within wait window; no trade.")
            log_row([datetime.now().isoformat(), 'NO_TRIGGER', symbol, qty, '', '', '', 'Above PDC but no red or crash within wait'])
            return

        stop_above = today_high or (prev_close * 1.01)
        stop_price = round(stop_above + 0.01, 2)
        
        note = f'Above PDC -> {trigger_type}'
        return place_short_bracket(contract, qty, entry_type='LMT', take_profit_pct=PROFIT_TARGET_PCT, stop_price=stop_price, note=note)

    else:
        print(f"{symbol} at/below PDC -> short immediately.")
        
        if today_high:
            stop_price = round(today_high + 0.01, 2)
            print(f"   Using today's high ${today_high:.2f} for stop loss: ${stop_price:.2f}")
        else:
            stop_price = round(prev_close + 0.01, 2)
            print(f"   Using previous close ${prev_close:.2f} for stop loss: ${stop_price:.2f}")
            
        return place_short_bracket(contract, qty, entry_type='LMT', take_profit_pct=PROFIT_TARGET_PCT, stop_price=stop_price, note='Below PDC immediate short')

# -----------------------
# ========== NIGHT SCAN & OPEN RUN ========== 
# -----------------------
def run_spike_scan_and_save():
    print(f"{datetime.now()}: Running spike scan (night-close job)...")
    
    # NEW: Reset daily order count at the beginning of each scan
    bot_state.reset_daily_orders()
    
    tickers = fetch_all_us_tickers()
    results = []
    bad_tickers = set()
    total_batches = math.ceil(len(tickers) / BATCH_SIZE)

    for batch_num, batch_start in enumerate(range(0, len(tickers), BATCH_SIZE), 1):
        batch = tickers[batch_start:batch_start + BATCH_SIZE]
        print(f"Scanning batch {batch_num}/{total_batches} ({len(batch)} tickers). Delay={current_delay:.2f}s")
        with ThreadPoolExecutor(max_workers=THREADS) as executor:
            future_to_ticker = {executor.submit(analyze_ticker, t): t for t in batch}
            for future in as_completed(future_to_ticker):
                t = future_to_ticker[future]
                try:
                    r = future.result()
                    if r == "bad":
                        bad_tickers.add(t)
                    elif r:
                        results.append(r)
                        print(f"Candidate: {r['Ticker']} {r['PercentGain']}% price {r['CurrentPrice']} spike: {r['SpikeDate']}")
                except Exception as e:
                    bad_tickers.add(t)
        if batch_num < total_batches:
            time.sleep(COOL_DOWN)

    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    if results:
        df = pd.DataFrame(results)
        
        print("\n🔍 Before sorting - Sample spike dates:")
        for i, row in df.head(5).iterrows():
            print(f"  {row['Ticker']}: Spike {row['SpikeDate']}, Gain {row['PercentGain']}%")
        
        df['SpikeDateObj'] = pd.to_datetime(df['SpikeDate'], errors='coerce')
        df = df.sort_values(['SpikeDateObj', 'PercentGain'], ascending=[False, False])
        
        print("\n✅ After sorting by RECENT spike date priority:")
        for i, row in df.head(MAX_CANDIDATES).iterrows():
            print(f"  {row['Ticker']}: Spike {row['SpikeDate']}, Gain {row['PercentGain']}%")
        
        out_file = f"spike_scanner_results_{timestamp}.csv"
        df.to_csv(out_file, index=False)
        print(f"\nSaved {len(df)} candidates to {out_file}")
        
        watchlist_file = "watchlist_next_open.csv"
        watchlist_data = df.head(MAX_CANDIDATES)[['Ticker','CurrentPrice', 'SpikeDate', 'PercentGain']]
        watchlist_data.to_csv(watchlist_file, index=False)
        
        bot_state.update_watchlist(watchlist_data.to_dict('records'))
        
        print(f"✅ Saved next-open watchlist to {watchlist_file}")
        print(f"   Selected {len(watchlist_data)} candidates with MOST RECENT spike dates")
        
    else:
        print("No results from scan.")
    
    if bad_tickers:
        with open(f"bad_tickers_{timestamp}.txt", "w") as f:
            f.write("\n".join(sorted(bad_tickers)))
        print(f"Saved bad tickers file with {len(bad_tickers)} entries.")

def run_open_jobs_from_watchlist():
    """Run trading logic for watchlist symbols during market hours"""
    watchlist_file = "watchlist_next_open.csv"
    if not os.path.exists(watchlist_file):
        print("No watchlist file for trading. Nothing to do.")
        return
        
    if not connect_ib():
        print("Unable to connect to IB for trading; aborting.")
        return
        
    df = pd.read_csv(watchlist_file)
    
    active_trades = bot_state.get_active_trades()
    traded_symbols = [trade['symbol'] for trade in active_trades]
    
    symbol_qty_list = []
    for _, row in df.iterrows():
        symbol = row['Ticker']
        
        if symbol in traded_symbols:
            print(f"📝 Already traded {symbol} today, skipping")
            continue
            
        price = float(row['CurrentPrice'])
        qty = int(CASH_PER_TRADE // price) if price > 0 else 0
        qty = min(qty, MAX_SHARES_PER_ORDER)
        if qty <= 0:
            print(f"Qty 0 for {symbol}; skipping.")
            continue
        
        spike_date = row.get('SpikeDate', 'Unknown')
        percent_gain = row.get('PercentGain', 0)
        
        symbol_qty_list.append((symbol, qty, spike_date, percent_gain))
        
    if not symbol_qty_list:
        print("No new trading opportunities found.")
        return
        
    print(f"🔄 Processing {len(symbol_qty_list)} trading candidates (sorted by RECENT spike date)...")
    print(f"📊 Daily orders: {bot_state.current_state['daily_order_count']}/{MAX_DAILY_ORDERS}")
    
    orders_placed = 0
    
    for symbol, qty, spike_date, percent_gain in symbol_qty_list:
        try:
            if not bot_state.can_trade_today():
                print(f"❌ Daily order limit reached ({MAX_DAILY_ORDERS}). Stopping trading for today.")
                break
                
            print(f"📈 Analyzing {symbol} for trade (Spike: {spike_date}, Gain: {percent_gain}%)...")
            if run_at_open_for_symbol(symbol, qty):
                orders_placed += 1
                print(f"✅ Successfully processed {symbol}")
                print(f"📊 Daily orders updated: {bot_state.current_state['daily_order_count']}/{MAX_DAILY_ORDERS}")
            
            time.sleep(2)
            
        except Exception as e:
            print(f"Error processing {symbol}: {e}")
            traceback.print_exc()
            log_row([datetime.now().isoformat(), 'ERROR', symbol, qty, '', '', '', str(e)])
    
    if orders_placed > 0:
        print(f"🎯 Trading session complete: {orders_placed} orders placed")
    else:
        print("📊 No new orders placed this session")

# -----------------------
# ========== SCHEDULER LOOP ==========
# -----------------------
def is_market_hours():
    now_ny = local_now_ny()
    current_time = now_ny.time()
    return NY_MARKET_OPEN <= current_time <= NY_MARKET_CLOSE

def local_now_ny():
    return datetime.now(NY_TZ)

def scheduler_loop(run_once=False):
    print("Scheduler started. Waiting for scheduled events (NY times).")
    print("⚠️ FIXED: Order placement logic corrected")
    print("⚠️ FIXED: Bracket orders properly configured")
    print("⚠️ FIXED: openOrders() error handling fixed")
    print("🔄 FIXED: Daily order count now resets at beginning of each scan")
    print("🔄 FIXED: Cover trades now use SMART routing instead of NASDAQ")
    print("⏱️ FIXED: 2-second delay added between cover trades")
    print(f"📅 FIXED: Now only covers positions that have exceeded {MAX_HOLD_DAYS} day max hold period")
    
    print(f"\n📋 Shortable Check Configuration:")
    print(f"   SHORTABLE_CHECK_ENABLED: {SHORTABLE_CHECK_ENABLED}")
    print(f"   MANUAL_SHORTABLE_OVERRIDE: {MANUAL_SHORTABLE_OVERRIDE}")
    print(f"   BYPASS_SHORTABLE_FOR: {BYPASS_SHORTABLE_FOR}")
    print(f"   FALLBACK_TO_ORDER_TEST: {FALLBACK_TO_ORDER_TEST}")
    
    last_scan_date = bot_state.current_state.get("last_scan_date")
    last_trading_day = bot_state.current_state.get("last_trading_day")
    
    active_trades = bot_state.get_active_trades()
    print(f"\n📊 CURRENT STATUS: {len(active_trades)} active trades, {bot_state.current_state['daily_order_count']}/{MAX_DAILY_ORDERS} orders today")
    for trade in active_trades:
        # Calculate hold time for display
        entry_time_str = trade.get("entry_time") or trade.get("timestamp")
        try:
            entry_time = datetime.fromisoformat(entry_time_str)
            hold_time = datetime.now() - entry_time
            hold_days = hold_time.days
            print(f"   - {trade['symbol']}: {trade['qty']} shares @ {trade['entry_price']} (held {hold_days} days)")
        except:
            print(f"   - {trade['symbol']}: {trade['qty']} shares @ {trade['entry_price']}")

    while True:
        try:
            now_ny = local_now_ny()
            today_date = now_ny.date().isoformat()
            current_time = now_ny.time()

            in_trading_hours = (NY_MARKET_OPEN <= current_time <= NY_MARKET_CLOSE)
            
            if current_time > NY_MARKET_CLOSE and last_scan_date != today_date:
                print(f"{datetime.now()}: After market close - running night scan.")
                print("🔄 NEW: Daily order count reset to 0 for new trading day")
                print("⚠️ NEW: Will select 15 candidates with MOST RECENT spike dates")
                run_spike_scan_and_save()
                last_scan_date = today_date
                bot_state.current_state["last_scan_date"] = today_date
                bot_state.save_state()
                if run_once:
                    print("run_once: exiting after scan.")
                    return

            if in_trading_hours:
                if last_trading_day != today_date:
                    print(f"🎯 MARKET OPEN - Trading session started. Will trade until 4:00 PM NY time.")
                    print(f"📊 Starting fresh with 0/{MAX_DAILY_ORDERS} orders for today")
                    last_trading_day = today_date
                    bot_state.current_state["last_trading_day"] = today_date
                    bot_state.save_state()
                
                if (os.path.exists("watchlist_next_open.csv") and 
                    bot_state.can_trade_today() and
                    connect_ib()):
                    
                    print(f"🔄 Checking for trading opportunities at {current_time.strftime('%H:%M')}...")
                    print(f"📊 Daily orders: {bot_state.current_state['daily_order_count']}/{MAX_DAILY_ORDERS}")
                    print("⚠️ Trading candidates sorted by MOST RECENT spike date")
                    print("⚠️ Will wait for red candle OR crash confirmation when above PDC")
                    run_open_jobs_from_watchlist()
                    
                    print(f"⏳ Waiting {TRADING_INTERVAL//60} minutes before next scan...")
                    time.sleep(TRADING_INTERVAL)
                else:
                    if not bot_state.can_trade_today():
                        print(f"📊 Daily order limit reached ({MAX_DAILY_ORDERS}). Monitoring existing positions only.")
                    elif not os.path.exists("watchlist_next_open.csv"):
                        print("📊 No watchlist found. Waiting for market close scan.")
                    
                    if ib.isConnected():
                        monitor_positions_and_orders()
                    
                    time.sleep(60)

            else:
                if ib.isConnected():
                    monitor_positions_and_orders()
                
                if current_time < NY_MARKET_OPEN:
                    time_until_open = (datetime.combine(now_ny.date(), NY_MARKET_OPEN, tzinfo=NY_TZ) - now_ny).total_seconds() / 60  
                    print(f"⏰ Market opens in {time_until_open:.1f} minutes. Waiting...")
                else:
                    print("💤 Market closed. Waiting for next trading day...")
                
                time.sleep(60)

        except KeyboardInterrupt:
            print("Scheduler stopped by user.")
            bot_state.save_state()
            return
        except Exception as e:
            print("Scheduler loop error:", e)
            traceback.print_exc()
            time.sleep(30)

# -----------------------
# ========== MAIN ==========
# -----------------------
if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description="Auto-schedule spike scanner + IBKR shorter")
    parser.add_argument('--test-now', action='store_true', help='Run scan and open jobs immediately (test mode)')
    parser.add_argument('--force-scan', action='store_true', help='Force run scan immediately regardless of time')
    parser.add_argument('--status', action='store_true', help='Show current bot status and exit')
    parser.add_argument('--bypass-shortable', action='store_true', help='Bypass shortable checks for testing')
    parser.add_argument('--debug-shortable', action='store_true', help='Enable debug output for shortable checks')
    parser.add_argument('--add-bypass', type=str, help='Add symbol to bypass shortable check list')
    parser.add_argument('--enable-override', action='store_true', help='Enable MANUAL_SHORTABLE_OVERRIDE')
    parser.add_argument('--disable-override', action='store_true', help='Disable MANUAL_SHORTABLE_OVERRIDE')
    parser.add_argument('--reset-orders', action='store_true', help='Reset daily order count to 0')
    parser.add_argument('--set-max-hold', type=int, help=f'Set MAX_HOLD_DAYS (current: {MAX_HOLD_DAYS})')
    args = parser.parse_args()
    
    if args.set_max_hold:
        MAX_HOLD_DAYS = args.set_max_hold
        print(f"✅ Set MAX_HOLD_DAYS to {MAX_HOLD_DAYS}")
    
    if args.reset_orders:
        bot_state.reset_daily_orders()
        print("✅ Daily order count manually reset to 0")
        exit(0)
    
    if args.add_bypass:
        BYPASS_SHORTABLE_FOR.append(args.add_bypass.upper())
        print(f"✅ Added {args.add_bypass.upper()} to BYPASS_SHORTABLE_FOR list")
    
    if args.enable_override:
        print("✅ Enabled MANUAL_SHORTABLE_OVERRIDE")
        MANUAL_SHORTABLE_OVERRIDE = True
    
    if args.disable_override:
        print("✅ Disabled MANUAL_SHORTABLE_OVERRIDE")
        MANUAL_SHORTABLE_OVERRIDE = False
    
    if args.bypass_shortable:
        print("⚠️ SHORTABLE CHECKS BYPASSED FOR TESTING")
        SHORTABLE_CHECK_ENABLED = False
    
    if args.debug_shortable:
        print("✅ Enabled debug mode for shortable checks")
    
    if args.status:
        print("🤖 BOT STATUS:")
        active_trades = bot_state.get_active_trades()
        print(f"Active trades: {len(active_trades)}")
        for trade in active_trades:
            # Calculate hold time
            entry_time_str = trade.get("entry_time") or trade.get("timestamp")
            try:
                entry_time = datetime.fromisoformat(entry_time_str)
                hold_time = datetime.now() - entry_time
                hold_days = hold_time.days
                status_msg = f"(held {hold_days} days"
                if hold_days >= MAX_HOLD_DAYS:
                    status_msg += f" - EXCEEDS MAX_HOLD of {MAX_HOLD_DAYS} days!"
                else:
                    status_msg += f", {MAX_HOLD_DAYS - hold_days} days remaining)"
                print(f"  {trade['symbol']}: {trade['qty']} shares @ {trade['entry_price']} {status_msg}")
            except:
                print(f"  {trade['symbol']}: {trade['qty']} shares @ {trade['entry_price']} (entry time unknown)")
        print(f"Daily orders: {bot_state.current_state['daily_order_count']}/{MAX_DAILY_ORDERS}")
        print(f"Last scan: {bot_state.current_state['last_scan_date']}")
        print(f"Last trading day: {bot_state.current_state['last_trading_day']}")
        print(f"MAX_HOLD_DAYS: {MAX_HOLD_DAYS}")
        
        if "shortable_failures" in bot_state.current_state and bot_state.current_state["shortable_failures"]:
            print(f"\n📊 Shortable Failure History:")
            for symbol, count in bot_state.current_state["shortable_failures"].items():
                print(f"  {symbol}: {count} failures")
        exit(0)
    elif args.test_now:
        print("TEST MODE: running scan then open jobs immediately (no scheduling).")
        print("⚠️ FIXED: Order placement logic corrected")
        print(f"⚠️ Shortable check: {'ENABLED' if SHORTABLE_CHECK_ENABLED else 'DISABLED'}")
        print(f"⚠️ Manual override: {'ENABLED' if MANUAL_SHORTABLE_OVERRIDE else 'DISABLED'}")
        print("🔄 NEW: Daily order count will reset to 0 at beginning of scan")
        print("🔄 FIXED: Cover trades now use SMART routing")
        print("⏱️ FIXED: 2-second delay between cover trades")
        print(f"📅 FIXED: Now only covers positions that have exceeded {MAX_HOLD_DAYS} day max hold period")
        run_spike_scan_and_save()
        if connect_ib():
            run_open_jobs_from_watchlist()
        else:
            print("Unable to connect to IB in test mode.")
    elif args.force_scan:
        print("FORCE SCAN: running scan immediately.")
        print("🔄 NEW: Daily order count reset to 0")
        print("⚠️ NEW: Will select 15 candidates with MOST RECENT spike dates")
        run_spike_scan_and_save()
    else:
        scheduler_loop(run_once=False)
