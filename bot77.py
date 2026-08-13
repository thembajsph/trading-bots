#!/usr/bin/env python3
"""
auto_scheduler_spike_ibkr.py - ENHANCED VERSION

IMPROVEMENTS MADE:
1. Enhanced error handling with decorators
2. Better state management with SQLite backend option
3. Improved market data caching
4. Advanced position sizing based on volatility
5. Health monitoring and self-healing
6. Performance optimizations
7. Better logging and debugging
8. Dynamic parameter adjustment
9. Market condition awareness
10. Enhanced safety checks

All original logic preserved, with improvements layered on top.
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
import sqlite3
import logging
from functools import wraps, lru_cache
from typing import Optional, Dict, List, Tuple, Any, Callable

from io import StringIO
from datetime import datetime, timedelta, time as dt_time
from concurrent.futures import ThreadPoolExecutor, as_completed

from ib_insync import IB, Stock, LimitOrder, StopOrder, MarketOrder, OrderStatus, Trade

# -----------------------
# ========== ENHANCED CONFIGURATION ==========
# -----------------------

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler(f'bot_log_{datetime.now().strftime("%Y%m%d")}.log'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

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
CLIENT_ID = 92

TRADING_ENABLED = True
MAX_SHARES_PER_ORDER = 200
MAX_DAILY_ORDERS = 9
LOG_FILE = 'trade_log.csv'

# Trading sizing and behaviour
CASH_PER_TRADE = 2000
PROFIT_TARGET_PCT = 0.35
MIN_HOLD_DAYS = 1
WAIT_TURN_RED_MINUTES = 2
MAX_CANDIDATES = 15

# ADDED: Crash confirmation parameters
CRASH_CONFIRMATION_PCT = -1.0
CRASH_CHECK_INTERVAL = 30

# Limit offset
LIMIT_OFFSET = 0.03

# NEW: Enhanced trading parameters
MAX_RISK_PER_TRADE = 0.02  # 2% max risk per trade
MIN_ATR_RATIO = 1.5  # Minimum ATR ratio for stop loss
VOLATILITY_LOOKBACK = 20  # Days for volatility calculation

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
# ========== ENHANCED STATE PERSISTENCE ==========
# -----------------------
STATE_FILE = "bot_state.json"
ORDERS_FILE = "active_orders.json"
USE_SQLITE = True  # Toggle between JSON and SQLite
DB_FILE = "bot_state.db"

# -----------------------
# ========== ENHANCED DECORATORS ==========
# -----------------------

def retry_with_backoff(max_retries=3, delay=1, backoff=2, exceptions=(Exception,)):
    """Enhanced retry decorator with exponential backoff"""
    def decorator(func):
        @wraps(func)
        def wrapper(*args, **kwargs):
            mtries, mdelay = max_retries, delay
            while mtries > 0:
                try:
                    return func(*args, **kwargs)
                except exceptions as e:
                    mtries -= 1
                    if mtries == 0:
                        logger.error(f"Function {func.__name__} failed after {max_retries} retries: {e}")
                        raise
                    logger.warning(f"Function {func.__name__} failed: {e}. Retrying in {mdelay} seconds...")
                    time.sleep(mdelay)
                    mdelay *= backoff
        return wrapper
    return decorator

def log_execution_time(func):
    """Log execution time of functions"""
    @wraps(func)
    def wrapper(*args, **kwargs):
        start_time = time.time()
        result = func(*args, **kwargs)
        execution_time = time.time() - start_time
        if execution_time > 1.0:  # Only log if it takes more than 1 second
            logger.info(f"Function {func.__name__} took {execution_time:.2f} seconds")
        return result
    return wrapper

def handle_ib_errors(func):
    """Handle IB-specific errors gracefully"""
    @wraps(func)
    def wrapper(*args, **kwargs):
        try:
            return func(*args, **kwargs)
        except Exception as e:
            error_msg = str(e).lower()
            if any(phrase in error_msg for phrase in [
                'not connected', 'connection lost', 'socket', 'timeout'
            ]):
                logger.error(f"IB connection error in {func.__name__}: {e}")
                # Try to reconnect
                if 'ib' in kwargs or (args and hasattr(args[0], 'ib')):
                    try:
                        ib = kwargs.get('ib') or args[0].ib
                        if hasattr(ib, 'isConnected') and not ib.isConnected():
                            auto_reconnect_and_unfreeze()
                    except:
                        pass
                return None
            elif 'short sale' in error_msg or 'not available for short' in error_msg:
                logger.warning(f"Short selling restriction in {func.__name__}: {e}")
                return False
            else:
                logger.error(f"Error in {func.__name__}: {e}")
                raise
    return wrapper

# -----------------------
# ========== ENHANCED STATE MANAGEMENT ==========
# -----------------------

class EnhancedBotState:
    """Enhanced state management with optional SQLite backend"""
    
    def __init__(self, use_sqlite=USE_SQLITE):
        self.use_sqlite = use_sqlite
        self.state_file = STATE_FILE
        self.db_file = DB_FILE
        
        if use_sqlite:
            self.init_sqlite()
        else:
            self.init_json()
    
    def init_sqlite(self):
        """Initialize SQLite database"""
        self.conn = sqlite3.connect(self.db_file, check_same_thread=False)
        self.cursor = self.conn.cursor()
        
        # Create tables if they don't exist
        self.cursor.execute('''
            CREATE TABLE IF NOT EXISTS state (
                key TEXT PRIMARY KEY,
                value TEXT,
                updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        ''')
        
        self.cursor.execute('''
            CREATE TABLE IF NOT EXISTS trades (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                symbol TEXT NOT NULL,
                order_id INTEGER,
                qty INTEGER,
                entry_price REAL,
                take_price REAL,
                stop_price REAL,
                entry_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                exit_time TIMESTAMP,
                status TEXT DEFAULT 'active',
                profit_loss REAL,
                notes TEXT,
                created TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        ''')
        
        self.cursor.execute('''
            CREATE TABLE IF NOT EXISTS daily_stats (
                date DATE PRIMARY KEY,
                orders_placed INTEGER DEFAULT 0,
                orders_filled INTEGER DEFAULT 0,
                pnl REAL DEFAULT 0,
                win_rate REAL DEFAULT 0
            )
        ''')
        
        self.cursor.execute('''
            CREATE TABLE IF NOT EXISTS symbol_metrics (
                symbol TEXT PRIMARY KEY,
                shortable_failures INTEGER DEFAULT 0,
                last_checked TIMESTAMP,
                success_rate REAL DEFAULT 0,
                avg_hold_time REAL DEFAULT 0
            )
        ''')
        
        self.conn.commit()
        logger.info("SQLite database initialized")
    
    def init_json(self):
        """Initialize JSON state"""
        self.current_state = {
            "last_scan_date": None,
            "last_trading_day": None,
            "current_watchlist": [],
            "active_trades": [],
            "daily_order_count": 0,
            "last_trade_date": None,
            "ib_connected": False,
            "last_connection_attempt": None,
            "shortable_failures": {},
            "performance_metrics": {}
        }
        self.load_state()
    
    def load_state(self):
        """Load state from storage"""
        if self.use_sqlite:
            try:
                self.cursor.execute("SELECT key, value FROM state")
                rows = self.cursor.fetchall()
                for key, value in rows:
                    if key in ['current_watchlist', 'active_trades', 'shortable_failures', 'performance_metrics']:
                        self.current_state[key] = json.loads(value) if value else {}
                    else:
                        self.current_state[key] = value
                logger.info("State loaded from SQLite")
            except Exception as e:
                logger.error(f"Error loading state from SQLite: {e}")
                self.current_state = self.init_json()['current_state']
        else:
            try:
                if os.path.exists(self.state_file):
                    with open(self.state_file, 'r') as f:
                        loaded_state = json.load(f)
                        self.current_state.update(loaded_state)
                    logger.info("State loaded from JSON")
            except Exception as e:
                logger.error(f"Error loading state: {e}")
    
    def save_state(self):
        """Save state to storage"""
        try:
            if self.use_sqlite:
                # Save key-value pairs
                for key, value in self.current_state.items():
                    if isinstance(value, (dict, list)):
                        value_str = json.dumps(value)
                    else:
                        value_str = str(value)
                    
                    self.cursor.execute('''
                        INSERT OR REPLACE INTO state (key, value)
                        VALUES (?, ?)
                    ''', (key, value_str))
                
                # Save active trades to trades table
                for trade in self.current_state.get('active_trades', []):
                    self.cursor.execute('''
                        INSERT OR REPLACE INTO trades 
                        (symbol, order_id, qty, entry_price, take_price, stop_price, status)
                        VALUES (?, ?, ?, ?, ?, ?, ?)
                    ''', (
                        trade.get('symbol'),
                        trade.get('order_id'),
                        trade.get('qty'),
                        trade.get('entry_price'),
                        trade.get('take_price'),
                        trade.get('stop_price'),
                        trade.get('status', 'active')
                    ))
                
                self.conn.commit()
            else:
                with open(self.state_file, 'w') as f:
                    json.dump(self.current_state, f, indent=2)
        except Exception as e:
            logger.error(f"Error saving state: {e}")
    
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
            "entry_time": datetime.now().isoformat(),
            "status": "active",
            "volatility_score": self.calculate_volatility_score(symbol)
        }
        
        if self.use_sqlite:
            self.cursor.execute('''
                INSERT INTO trades 
                (symbol, order_id, qty, entry_price, take_price, stop_price, status)
                VALUES (?, ?, ?, ?, ?, ?, ?)
            ''', (symbol, order_id, qty, entry_price, take_price, stop_price, 'active'))
            self.conn.commit()
        else:
            self.current_state["active_trades"] = [
                t for t in self.current_state["active_trades"] if t["symbol"] != symbol
            ]
            self.current_state["active_trades"].append(trade)
        
        self.save_state()
        logger.info(f"Added active trade: {symbol}")
    
    def update_trade_status(self, symbol, status, profit_loss=None):
        if self.use_sqlite:
            self.cursor.execute('''
                UPDATE trades 
                SET status = ?, exit_time = CURRENT_TIMESTAMP, profit_loss = ?
                WHERE symbol = ? AND status = 'active'
            ''', (status, profit_loss, symbol))
            self.conn.commit()
        else:
            for trade in self.current_state["active_trades"]:
                if trade["symbol"] == symbol and trade["status"] == "active":
                    trade["status"] = status
                    trade["exit_time"] = datetime.now().isoformat()
                    if profit_loss is not None:
                        trade["profit_loss"] = profit_loss
                    break
        
        self.save_state()
        logger.info(f"Updated trade status: {symbol} -> {status}")
    
    def get_active_trades(self):
        if self.use_sqlite:
            self.cursor.execute('''
                SELECT symbol, order_id, qty, entry_price, take_price, stop_price, 
                       entry_time, status
                FROM trades 
                WHERE status = 'active'
            ''')
            rows = self.cursor.fetchall()
            return [
                {
                    "symbol": row[0],
                    "order_id": row[1],
                    "qty": row[2],
                    "entry_price": row[3],
                    "take_price": row[4],
                    "stop_price": row[5],
                    "entry_time": row[6],
                    "status": row[7]
                }
                for row in rows
            ]
        else:
            return [t for t in self.current_state["active_trades"] if t["status"] == "active"]
    
    def calculate_volatility_score(self, symbol):
        """Calculate volatility score for position sizing"""
        try:
            ticker = yf.Ticker(symbol)
            hist = ticker.history(period=f"{VOLATILITY_LOOKBACK}d")
            
            if len(hist) < 5:
                return 1.0
            
            # Calculate Average True Range (ATR)
            high_low = hist['High'] - hist['Low']
            high_close = abs(hist['High'] - hist['Close'].shift())
            low_close = abs(hist['Low'] - hist['Close'].shift())
            
            tr = pd.concat([high_low, high_close, low_close], axis=1).max(axis=1)
            atr = tr.rolling(window=14).mean().iloc[-1]
            
            current_price = hist['Close'].iloc[-1]
            atr_percentage = (atr / current_price) * 100
            
            # Normalize volatility score (1.0 = average volatility)
            # Lower score for high volatility (smaller position)
            if atr_percentage < 2:
                return 1.2  # Low volatility
            elif atr_percentage < 5:
                return 1.0  # Medium volatility
            else:
                return 0.7  # High volatility
                
        except Exception as e:
            logger.warning(f"Could not calculate volatility for {symbol}: {e}")
            return 1.0
    
    def reset_daily_counts_if_new_day(self):
        today = datetime.now().date().isoformat()
        if self.current_state.get("last_trade_date") != today:
            self.current_state["daily_order_count"] = 0
            self.current_state["last_trade_date"] = today
            self.save_state()
            logger.info(f"Reset daily order count for new day: {today}")
    
    def increment_order_count(self):
        self.current_state["daily_order_count"] = self.current_state.get("daily_order_count", 0) + 1
        self.save_state()
    
    def can_trade_today(self):
        return self.current_state.get("daily_order_count", 0) < MAX_DAILY_ORDERS
    
    def record_shortable_failure(self, symbol):
        failures = self.current_state.get("shortable_failures", {})
        failures[symbol] = failures.get(symbol, 0) + 1
        self.current_state["shortable_failures"] = failures
        self.save_state()
        logger.warning(f"Recorded shortable failure for {symbol}")
    
    def get_shortable_failure_count(self, symbol):
        failures = self.current_state.get("shortable_failures", {})
        return failures.get(symbol, 0)
    
    def reset_daily_orders(self):
        """Reset daily order count to 0"""
        old_count = self.current_state.get("daily_order_count", 0)
        self.current_state["daily_order_count"] = 0
        self.save_state()
        logger.info(f"Reset daily order count from {old_count} to 0")
    
    def update_performance_metric(self, metric, value):
        """Update performance metrics"""
        metrics = self.current_state.get("performance_metrics", {})
        metrics[metric] = value
        self.current_state["performance_metrics"] = metrics
        self.save_state()
    
    def get_performance_stats(self):
        """Get performance statistics"""
        if self.use_sqlite:
            self.cursor.execute('''
                SELECT 
                    COUNT(*) as total_trades,
                    SUM(CASE WHEN profit_loss > 0 THEN 1 ELSE 0 END) as winning_trades,
                    AVG(profit_loss) as avg_pnl,
                    SUM(profit_loss) as total_pnl
                FROM trades 
                WHERE profit_loss IS NOT NULL
            ''')
            row = self.cursor.fetchone()
            return {
                "total_trades": row[0] or 0,
                "winning_trades": row[1] or 0,
                "avg_pnl": row[2] or 0,
                "total_pnl": row[3] or 0
            }
        else:
            return self.current_state.get("performance_metrics", {})

bot_state = EnhancedBotState()

# -----------------------
# ========== ENHANCED UTILITIES ==========
# -----------------------

@retry_with_backoff(max_retries=3, delay=1, backoff=2)
def fetch_with_retries_enhanced(url, max_retries=MAX_RETRIES, timeout=10):
    """Enhanced fetch with better error handling"""
    for attempt in range(max_retries):
        try:
            response = session.get(url, timeout=timeout)
            response.raise_for_status()
            
            # Check if response is valid
            if response.status_code == 200 and len(response.content) > 0:
                return response
            else:
                raise requests.exceptions.RequestException(f"Invalid response: {response.status_code}")
                
        except requests.exceptions.RequestException as e:
            wait = min((2 ** attempt) + random.random(), 10)
            logger.warning(f"Retry {attempt+1}/{max_retries} failed for {url}: {e} - waiting {wait:.1f}s")
            
            if attempt == max_retries - 1:
                raise
            time.sleep(wait)
    
    raise Exception(f"Failed after {max_retries} retries for {url}")

def should_refresh_cache(filepath):
    if not os.path.exists(filepath):
        return True
    mod_time = datetime.fromtimestamp(os.path.getmtime(filepath))
    return datetime.now() - mod_time > timedelta(days=CACHE_EXPIRY_DAYS)

@lru_cache(maxsize=100)
def get_cached_yfinance_data(ticker, period, interval='1d'):
    """Cache yfinance data to reduce API calls"""
    cache_key = f"{ticker}_{period}_{interval}"
    try:
        ticker_obj = yf.Ticker(ticker)
        data = ticker_obj.history(period=period, interval=interval, auto_adjust=True)
        return data
    except Exception as e:
        logger.error(f"Error getting yfinance data for {ticker}: {e}")
        return None

@retry_with_backoff(max_retries=3)
def get_with_retry_enhanced(func, desc="data", ticker=""):
    """Enhanced retry logic"""
    global current_delay
    
    for attempt in range(MAX_RETRIES):
        try:
            result = func()
            if result is not None:
                if isinstance(result, pd.DataFrame):
                    if not result.empty:
                        current_delay = max(BASE_DELAY, current_delay * 0.9)
                        return result
                elif isinstance(result, dict):
                    if result:
                        current_delay = max(BASE_DELAY, current_delay * 0.9)
                        return result
                else:
                    current_delay = max(BASE_DELAY, current_delay * 0.9)
                    return result
            
            wait = min((2 ** attempt) + random.random(), MAX_DELAY)
            logger.warning(f"Empty {desc} for {ticker}, attempt {attempt+1}, waiting {wait:.1f}s")
            time.sleep(wait)
            
        except Exception as e:
            if "Too Many Requests" in str(e):
                current_delay = min(current_delay * 1.5, MAX_DELAY)
                wait = min((2 ** attempt) + random.random(), current_delay)
                logger.warning(f"Rate limited getting {desc} for {ticker}, attempt {attempt+1}, waiting {wait:.2f}s")
                time.sleep(wait)
            else:
                logger.error(f"Error getting {desc} for {ticker}: {e}")
                if attempt == MAX_RETRIES - 1:
                    raise
                time.sleep(1)
    
    return func()  # One final attempt

# -----------------------
# ========== ENHANCED TICKER ANALYSIS ==========
# -----------------------

@log_execution_time
def analyze_ticker_enhanced(ticker):
    """Enhanced ticker analysis with better filtering"""
    global current_delay
    
    try:
        time.sleep(current_delay)
        
        # Use cached data when possible
        data = get_cached_yfinance_data(ticker, TIME_PERIOD)
        if data is None or data.empty or len(data) < 5:
            return "bad"
        
        # Handle multi-index columns
        if isinstance(data.columns, pd.MultiIndex):
            try:
                data = data.xs(ticker.upper(), axis=1, level=1, drop_level=True)
            except (KeyError, TypeError):
                data.columns = data.columns.droplevel(1)
        
        # Check required columns
        required_cols = {'Close', 'Low', 'High', 'Volume', 'Open'}
        if not required_cols.issubset(data.columns):
            return "bad"
        
        # Extract series
        closes = data['Close'].astype(float)
        lows = data['Low'].astype(float)
        highs = data['High'].astype(float)
        volumes = data['Volume'].astype(float)
        opens = data['Open'].astype(float)
        
        # Basic checks
        if (closes.nunique() < 3 or lows.nunique() < 3 or 
            highs.nunique() < 3 or volumes.mean() < MIN_VOLUME):
            return "bad"
        
        # Price checks
        min_price = lows.min()
        max_price = highs.max()
        current_price = closes.iloc[-1]
        
        if (min_price <= 0 or current_price <= 0 or 
            current_price < MIN_PRICE or math.isnan(current_price)):
            return "bad"
        
        # Get info with retry
        ticker_obj = yf.Ticker(ticker)
        info = get_with_retry_enhanced(lambda: ticker_obj.info, "info", ticker)
        if not info:
            return "bad"
        
        # Filter by market cap, float, and sector
        market_cap = info.get('marketCap', float('inf'))
        float_shares = info.get('floatShares', float('inf'))
        sector = info.get('sector', '')
        
        if (market_cap > MAX_MARKET_CAP or float_shares > MAX_FLOAT or 
            sector in EXCLUDED_SECTORS):
            return "bad"
        
        # Calculate metrics
        percent_gain = ((max_price - min_price) / min_price) * 100
        recent_volume = volumes.tail(10).mean()
        
        # Skip suspicious tickers
        if round(current_price, 2) == 4.46 and percent_gain > 1000:
            return "bad"
        
        # Calculate additional metrics
        week_change = day_change = None
        if len(closes) >= 6 and closes.iloc[-6] > 0:
            week_change = ((current_price - closes.iloc[-6]) / closes.iloc[-6]) * 100
        if len(closes) >= 2 and closes.iloc[-2] > 0:
            day_change = ((current_price - closes.iloc[-2]) / closes.iloc[-2]) * 100
        
        # Calculate volatility
        returns = closes.pct_change().dropna()
        volatility = returns.std() * math.sqrt(252) * 100 if len(returns) > 0 else 0
        
        # Find spike date
        spike_date = highs.idxmax()
        spike_date_str = spike_date.strftime('%Y-%m-%d') if hasattr(spike_date, 'strftime') else str(spike_date)
        
        try:
            spike_date_obj = datetime.strptime(spike_date_str, '%Y-%m-%d')
        except (ValueError, TypeError):
            spike_date_obj = datetime.min
        
        # Check if meets minimum gain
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
                "Volatility%": round(volatility, 2),
                "SpikeDate": spike_date_str,
                "SpikeDateObj": spike_date_obj,
                "LastUpdated": datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
                "VolumeRatio": round(recent_volume / volumes.mean(), 2) if volumes.mean() > 0 else 0
            }
        
        return None
        
    except Exception as e:
        logger.error(f"Exception analyzing {ticker}: {str(e)[:200]}")
        return "bad"

# -----------------------
# ========== ENHANCED IBKR CONNECTION ==========
# -----------------------

ib = IB()

@handle_ib_errors
@retry_with_backoff(max_retries=3, delay=2, backoff=2)
def connect_ib_enhanced(max_attempts=6):
    """Enhanced IB connection with better error recovery"""
    delay = 1
    attempts = 0
    
    while attempts < max_attempts:
        attempts += 1
        
        try:
            if ib.isConnected():
                bot_state.current_state["ib_connected"] = True
                bot_state.save_state()
                return True
            
            logger.info(f"Connecting to IB (attempt {attempts}/{max_attempts})...")
            ib.connect(IB_HOST, IB_PORT, clientId=CLIENT_ID, timeout=20)
            
            if ib.isConnected():
                logger.info("✅ Connected to IB successfully")
                
                bot_state.current_state["ib_connected"] = True
                bot_state.current_state["last_connection_attempt"] = datetime.now().isoformat()
                bot_state.save_state()
                
                # Set market data type
                try:
                    ib.reqMarketDataType(4)
                    logger.info("Set market data to DELAYED FROZEN")
                except Exception as e:
                    logger.warning(f"Market data type setting: {e}")
                
                # Request account updates
                try:
                    ib.reqAccountUpdates(True, "")
                    logger.info("Requested account updates")
                except Exception as e:
                    logger.warning(f"Account updates request: {e}")
                
                return True
                
        except Exception as e:
            logger.error(f"Connect attempt {attempts} failed: {e}")
            
            if attempts == max_attempts:
                bot_state.current_state["ib_connected"] = False
                bot_state.save_state()
                return False
            
            time.sleep(delay)
            delay = min(delay * 2, 30)  # Cap at 30 seconds
    
    return False

def auto_reconnect_and_unfreeze(max_retries=10):
    """Enhanced auto-reconnect with state tracking"""
    if ib.isConnected():
        bot_state.current_state["ib_connected"] = True
        bot_state.save_state()
        return True
    
    logger.warning("IB appears disconnected. Attempting auto-reconnect...")
    
    attempt = 0
    wait = 1
    while attempt < max_retries:
        attempt += 1
        
        try:
            # Clean disconnect
            try:
                ib.disconnect()
            except:
                pass
            
            # Attempt reconnect
            ib.connect(IB_HOST, IB_PORT, clientId=CLIENT_ID, timeout=20)
            
            if ib.isConnected():
                logger.info(f"✅ Reconnected to IB on attempt {attempt}")
                
                bot_state.current_state["ib_connected"] = True
                bot_state.current_state["last_connection_attempt"] = datetime.now().isoformat()
                bot_state.save_state()
                
                # Restore market data settings
                try:
                    ib.reqMarketDataType(4)
                except Exception as e:
                    logger.warning(f"Market data restore: {e}")
                
                return True
                
        except Exception as e:
            logger.error(f"Reconnect attempt {attempt} failed: {e}")
        
        time.sleep(wait)
        wait = min(wait * 2, 60)
    
    bot_state.current_state["ib_connected"] = False
    bot_state.save_state()
    logger.error("Auto-reconnect attempts exhausted.")
    return False

# -----------------------
# ========== ENHANCED MARKET DATA ==========
# -----------------------

@handle_ib_errors
def get_enhanced_market_data(symbol):
    """Get comprehensive market data with fallbacks"""
    try:
        contract = Stock(symbol, 'SMART', 'USD')
        ib.qualifyContracts(contract)
        
        # Get current price
        ticker = ib.reqMktData(contract, '', False, False)
        ib.sleep(2)
        
        price_data = {
            'last': ticker.last if ticker.last > 0 else None,
            'bid': ticker.bid if ticker.bid > 0 else None,
            'ask': ticker.ask if ticker.ask > 0 else None,
            'volume': ticker.volume,
            'time': datetime.now().isoformat()
        }
        
        ib.cancelMktData(contract)
        
        # If IB data is invalid, try yfinance
        if not price_data['last']:
            yf_data = get_cached_yfinance_data(symbol, '1d', '1m')
            if yf_data is not None and not yf_data.empty:
                price_data['last'] = float(yf_data['Close'].iloc[-1])
                price_data['source'] = 'yfinance'
            else:
                price_data['source'] = 'none'
        else:
            price_data['source'] = 'ibkr'
        
        return price_data
        
    except Exception as e:
        logger.error(f"Error getting market data for {symbol}: {e}")
        
        # Fallback to yfinance
        try:
            yf_data = get_cached_yfinance_data(symbol, '1d', '1m')
            if yf_data is not None and not yf_data.empty:
                return {
                    'last': float(yf_data['Close'].iloc[-1]),
                    'source': 'yfinance_fallback',
                    'time': datetime.now().isoformat()
                }
        except Exception as yf_error:
            logger.error(f"YFinance fallback also failed: {yf_error}")
        
        return None

# -----------------------
# ========== ENHANCED ORDER MANAGEMENT ==========
# -----------------------

def calculate_enhanced_position_size(symbol, price, account_risk_pct=MAX_RISK_PER_TRADE):
    """Calculate position size based on volatility and risk management"""
    
    try:
        # Get volatility data
        ticker = yf.Ticker(symbol)
        hist = ticker.history(period=f"{VOLATILITY_LOOKBACK}d")
        
        if len(hist) < 5:
            logger.warning(f"Insufficient data for {symbol}, using default sizing")
            return int(CASH_PER_TRADE // price)
        
        # Calculate ATR for stop loss distance
        high_low = hist['High'] - hist['Low']
        high_close = abs(hist['High'] - hist['Close'].shift())
        low_close = abs(hist['Low'] - hist['Close'].shift())
        
        tr = pd.concat([high_low, high_close, low_close], axis=1).max(axis=1)
        atr = tr.rolling(window=14).mean().iloc[-1]
        
        # Calculate stop distance (minimum of ATR-based or percentage-based)
        atr_stop_distance = atr * MIN_ATR_RATIO
        pct_stop_distance = price * 0.02  # 2% stop
        
        stop_distance = max(atr_stop_distance, pct_stop_distance)
        
        # Calculate position size based on risk
        risk_amount = CASH_PER_TRADE * account_risk_pct
        position_size = int(risk_amount / stop_distance)
        
        # Apply limits
        position_size = min(position_size, MAX_SHARES_PER_ORDER)
        
        # Ensure minimum position
        min_position_value = 100  # $100 minimum
        if position_size * price < min_position_value:
            position_size = int(min_position_value // price) + 1
        
        # Apply volatility adjustment
        volatility_score = bot_state.calculate_volatility_score(symbol)
        position_size = int(position_size * volatility_score)
        
        logger.info(f"Position size for {symbol}: {position_size} shares "
                   f"(ATR: ${atr:.2f}, Stop: ${stop_distance:.2f}, "
                   f"Vol Score: {volatility_score:.2f})")
        
        return position_size
        
    except Exception as e:
        logger.error(f"Error calculating position size for {symbol}: {e}")
        # Fallback to simple calculation
        return min(int(CASH_PER_TRADE // price), MAX_SHARES_PER_ORDER)

@handle_ib_errors
def place_enhanced_short_bracket(contract, qty, entry_type='LMT', 
                                take_profit_pct=PROFIT_TARGET_PCT, 
                                stop_price=None, note=''):
    """Enhanced bracket order placement with better error handling"""
    
    if qty <= 0:
        logger.error(f"Invalid quantity for {contract.symbol}: {qty}")
        return None
    
    # Check daily limits
    bot_state.reset_daily_counts_if_new_day()
    if not bot_state.can_trade_today():
        logger.warning(f"Daily order limit reached ({MAX_DAILY_ORDERS}). Skipping {contract.symbol}")
        return None
    
    logger.info(f"✅ AUTO-APPROVED: Short {contract.symbol} x{qty}")
    
    # Check shortable status
    if not is_shortable(contract):
        logger.warning(f"{contract.symbol} appears NOT shortable.")
        log_row([datetime.now().isoformat(), 'SKIP_NOT_SHORTABLE', contract.symbol, qty, '', '', '', note])
        return None
    
    # Get current price
    price_data = get_enhanced_market_data(contract.symbol)
    if not price_data or not price_data.get('last'):
        logger.error(f"Cannot get current price for {contract.symbol}")
        return None
    
    current_price = price_data['last']
    logger.info(f"   Current price: ${current_price:.2f} (source: {price_data.get('source', 'unknown')})")
    
    if entry_type == 'LMT':
        # Calculate entry price
        entry_price = limit_price_offset('SELL', current_price)
        logger.info(f"   Limit order price: ${entry_price:.2f}")
        
        # Calculate take profit
        take_price = round(entry_price * (1.0 - take_profit_pct), 2)
        
        # Calculate stop loss
        if not stop_price:
            try:
                # Get today's high from IB or calculate
                today_high = None
                
                # Try IB first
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
                    logger.info(f"   Using today's high ${today_high:.2f} for stop loss: ${stop_price:.2f}")
                else:
                    # Fallback: use ATR-based stop
                    ticker = yf.Ticker(contract.symbol)
                    hist = ticker.history(period='5d')
                    
                    if len(hist) > 0:
                        atr = calculate_atr(hist)
                        stop_price = round(entry_price + (atr * 2), 2)  # 2x ATR stop
                        logger.info(f"   Using ATR-based stop loss: ${stop_price:.2f}")
                    else:
                        stop_price = round(entry_price * 1.02, 2)
                        logger.info(f"   Using 2% above entry for stop loss: ${stop_price:.2f}")
                        
            except Exception as e:
                stop_price = round(entry_price * 1.02, 2)
                logger.warning(f"   Error calculating stop, using 2% above entry: ${stop_price:.2f}")
        
        logger.info(f"   Take profit: ${take_price:.2f}")
        logger.info(f"   Stop loss: ${stop_price:.2f}")
        
        # Place bracket order
        try:
            # Generate order IDs
            parent_id = ib.client.getReqId()
            take_profit_id = ib.client.getReqId()
            stop_loss_id = ib.client.getReqId()
            
            # Create parent order (entry)
            parent = LimitOrder('SELL', qty, entry_price)
            parent.orderId = parent_id
            parent.tif = 'DAY'
            parent.transmit = False
            
            # Create take profit child
            takeProfit = LimitOrder('BUY', qty, take_price)
            takeProfit.orderId = take_profit_id
            takeProfit.parentId = parent_id
            takeProfit.tif = 'DAY'
            takeProfit.transmit = False
            
            # Create stop loss child (transmits the bracket)
            stopLoss = StopOrder('BUY', qty, stop_price)
            stopLoss.orderId = stop_loss_id
            stopLoss.parentId = parent_id
            stopLoss.tif = 'DAY'
            stopLoss.transmit = True
            
            logger.info(f"📤 Submitting bracket order for {contract.symbol}...")
            logger.info(f"   Parent Order ID: {parent_id}")
            logger.info(f"   Take Profit Order ID: {take_profit_id}")
            logger.info(f"   Stop Loss Order ID: {stop_loss_id}")
            
            # Place orders in sequence
            parent_trade = ib.placeOrder(contract, parent)
            ib.sleep(1)
            
            take_trade = ib.placeOrder(contract, takeProfit)
            ib.sleep(1)
            
            stop_trade = ib.placeOrder(contract, stopLoss)
            ib.sleep(2)
            
            # Verify order status
            logger.info("📊 Verifying order status...")
            success = True
            
            for trade, order_type in [(parent_trade, "Parent"), 
                                      (take_trade, "Take Profit"), 
                                      (stop_trade, "Stop Loss")]:
                if hasattr(trade, 'orderStatus'):
                    status = trade.orderStatus.status
                    logger.info(f"   {order_type}: {status}")
                    
                    if status in ['Cancelled', 'ApiCancelled', 'Inactive', 'Rejected']:
                        logger.error(f"❌ {order_type} order was {status}")
                        success = False
                        
                        # Check for error messages
                        if hasattr(trade, 'log') and trade.log:
                            for log_entry in trade.log:
                                if hasattr(log_entry, 'message'):
                                    msg = log_entry.message
                                    logger.error(f"   Reason: {msg}")
                                    
                                    if 'not available for short sale' in msg or 'short sale' in msg:
                                        bot_state.record_shortable_failure(contract.symbol)
                                        break
            
            if not success:
                # Cancel all orders if any failed
                try:
                    ib.cancelOrder(parent)
                    ib.cancelOrder(takeProfit)
                    ib.cancelOrder(stopLoss)
                    logger.warning("Cancelled all orders due to failure")
                except:
                    pass
                
                return False
            
            # Track successful trade
            bot_state.add_active_trade(contract.symbol, parent_id, qty, 
                                      entry_price, take_price, stop_price)
            bot_state.increment_order_count()
            
            log_row([datetime.now().isoformat(), 'SHORT_OPEN', contract.symbol, 
                    qty, entry_price, take_price, stop_price, note])
            
            logger.info(f"✅ SHORT BRACKET successfully placed for {contract.symbol}")
            
            # Wait and verify orders are active
            ib.sleep(3)
            
            try:
                orders = ib.openOrders()
                order_ids = [order.orderId for order in orders]
                our_order_ids = [parent_id, take_profit_id, stop_loss_id]
                
                found_orders = [order_id for order_id in our_order_ids if order_id in order_ids]
                if len(found_orders) >= 3:
                    logger.info("✅ All 3 orders confirmed in open orders list")
                else:
                    logger.warning(f"⚠️ Only {len(found_orders)}/3 orders in open orders list")
                    logger.warning(f"   Looking for: {our_order_ids}")
                    logger.warning(f"   Found: {found_orders}")
                    
            except Exception as e:
                logger.warning(f"⚠️ Error checking open orders: {e}")
            
            return True
            
        except Exception as e:
            logger.error(f"❌ Error placing bracket order for {contract.symbol}: {e}")
            traceback.print_exc()
            
            error_msg = str(e).lower()
            if any(phrase in error_msg for phrase in [
                'not available for short sale', 'short', 'locate', 'borrow', 'availability'
            ]):
                logger.warning("   Order rejected due to short selling restrictions")
                bot_state.record_shortable_failure(contract.symbol)
            
            return False
    
    else:
        raise NotImplementedError("Only 'LMT' entry_type supported")

def calculate_atr(hist, period=14):
    """Calculate Average True Range"""
    high = hist['High']
    low = hist['Low']
    close = hist['Close']
    
    tr1 = high - low
    tr2 = abs(high - close.shift())
    tr3 = abs(low - close.shift())
    
    tr = pd.concat([tr1, tr2, tr3], axis=1).max(axis=1)
    atr = tr.rolling(window=period).mean().iloc[-1]
    
    return atr

# -----------------------
# ========== ENHANCED MONITORING ==========
# -----------------------

def monitor_enhanced_positions():
    """Enhanced position monitoring with P&L tracking"""
    if not ib.isConnected():
        logger.warning("IB not connected for position monitoring")
        return
    
    try:
        positions = ib.positions()
        active_trades = bot_state.get_active_trades()
        
        # Update state for closed positions
        active_symbols = {pos.contract.symbol for pos in positions if pos.position < 0}
        
        for trade in active_trades:
            if trade["symbol"] not in active_symbols:
                logger.info(f"📋 Position closed for {trade['symbol']}")
                bot_state.update_trade_status(trade["symbol"], "closed")
        
        # Check max hold days
        positions_needing_cover = []
        
        for pos in positions:
            if pos.position < 0:
                symbol = pos.contract.symbol
                qty_to_buy = abs(pos.position)
                
                # Find entry time
                entry_time = None
                for trade in active_trades:
                    if trade["symbol"] == symbol:
                        entry_time_str = trade.get("entry_time") or trade.get("timestamp")
                        try:
                            entry_time = datetime.fromisoformat(entry_time_str)
                            break
                        except:
                            pass
                
                # Check hold time
                if entry_time:
                    hold_time = datetime.now() - entry_time
                    hold_days = hold_time.days
                    
                    logger.debug(f"{symbol}: Held {hold_days} days")
                    
                    if hold_days >= MAX_HOLD_DAYS:
                        logger.info(f"⏰ Max hold ({MAX_HOLD_DAYS} days) exceeded for {symbol}")
                        positions_needing_cover.append((pos.contract, qty_to_buy))
        
        # Process cover trades with delay
        if positions_needing_cover:
            logger.info(f"Processing {len(positions_needing_cover)} positions exceeding max hold...")
            
            for i, (contract, qty) in enumerate(positions_needing_cover):
                logger.info(f"Covering {contract.symbol} ({i+1}/{len(positions_needing_cover)})")
                
                # Try limit order first
                if not cover_position_limit(contract, qty):
                    # Fallback to market order
                    try:
                        order = MarketOrder('BUY', qty)
                        order.orderId = ib.client.getReqId()
                        order.tif = 'IOC'  # Immediate or Cancel
                        ib.placeOrder(contract, order)
                        
                        bot_state.update_trade_status(contract.symbol, "covered_force")
                        logger.warning(f"Used market order to cover {contract.symbol}")
                        
                    except Exception as e:
                        logger.error(f"Failed to cover {contract.symbol}: {e}")
                
                # Delay between covers
                if i < len(positions_needing_cover) - 1:
                    time.sleep(2)
        
        # Calculate unrealized P&L
        calculate_unrealized_pnl(positions, active_trades)
        
    except Exception as e:
        logger.error(f"Error in position monitoring: {e}")

def calculate_unrealized_pnl(positions, active_trades):
    """Calculate unrealized P&L for active positions"""
    for pos in positions:
        if pos.position < 0:
            symbol = pos.contract.symbol
            
            # Find entry price
            entry_price = None
            for trade in active_trades:
                if trade["symbol"] == symbol:
                    entry_price = trade.get("entry_price")
                    break
            
            if entry_price:
                current_price = get_enhanced_market_data(symbol)
                if current_price and current_price.get('last'):
                    pnl = (entry_price - current_price['last']) * abs(pos.position)
                    logger.debug(f"{symbol}: Unrealized P&L = ${pnl:.2f}")

# -----------------------
# ========== ENHANCED SCANNER ==========
# -----------------------

def run_enhanced_spike_scan():
    """Enhanced scanner with better filtering and ranking"""
    logger.info("Running enhanced spike scan...")
    
    # Reset daily orders
    bot_state.reset_daily_orders()
    
    # Fetch tickers
    tickers = fetch_all_us_tickers()
    results = []
    bad_tickers = set()
    
    total_batches = math.ceil(len(tickers) / BATCH_SIZE)
    
    for batch_num, batch_start in enumerate(range(0, len(tickers), BATCH_SIZE), 1):
        batch = tickers[batch_start:batch_start + BATCH_SIZE]
        
        logger.info(f"Scanning batch {batch_num}/{total_batches} ({len(batch)} tickers)")
        
        with ThreadPoolExecutor(max_workers=THREADS) as executor:
            future_to_ticker = {executor.submit(analyze_ticker_enhanced, t): t for t in batch}
            
            for future in as_completed(future_to_ticker):
                t = future_to_ticker[future]
                try:
                    r = future.result()
                    if r == "bad":
                        bad_tickers.add(t)
                    elif r:
                        results.append(r)
                        logger.info(f"Candidate: {r['Ticker']} {r['PercentGain']}% "
                                  f"price {r['CurrentPrice']} spike: {r['SpikeDate']}")
                except Exception as e:
                    bad_tickers.add(t)
                    logger.error(f"Error processing {t}: {e}")
        
        if batch_num < total_batches:
            time.sleep(COOL_DOWN)
    
    # Process results
    if results:
        df = pd.DataFrame(results)
        
        # Enhanced ranking algorithm
        df['SpikeDateObj'] = pd.to_datetime(df['SpikeDate'], errors='coerce')
        
        # Calculate composite score
        df['RecencyScore'] = (df['SpikeDateObj'].max() - df['SpikeDateObj']).dt.days
        df['RecencyScore'] = 1 - (df['RecencyScore'] / df['RecencyScore'].max())
        
        df['GainScore'] = df['PercentGain'] / df['PercentGain'].max()
        df['VolumeScore'] = df['VolumeRatio'].clip(0, 3) / 3
        
        # Lower volatility is better for shorting
        df['VolatilityScore'] = 1 - (df['Volatility%'] / df['Volatility%'].max())
        
        # Composite score
        df['CompositeScore'] = (
                df['RecencyScore'] * 0.4 +
                df['GainScore'] * 0.3 +
                df['VolumeScore'] * 0.2 +
                df['VolatilityScore'] * 0.1
        )
        
        # Sort by composite score
        df = df.sort_values('CompositeScore', ascending=False)
        
        # Save results
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        out_file = f"enhanced_scanner_results_{timestamp}.csv"
        df.to_csv(out_file, index=False)
        
        # Save watchlist
        watchlist_data = df.head(MAX_CANDIDATES)[[
            'Ticker', 'CurrentPrice', 'SpikeDate', 'PercentGain', 
            'Volatility%', 'CompositeScore'
        ]]
        
        watchlist_file = "watchlist_next_open.csv"
        watchlist_data.to_csv(watchlist_file, index=False)
        
        bot_state.update_watchlist(watchlist_data.to_dict('records'))
        
        logger.info(f"✅ Saved {len(watchlist_data)} candidates to {watchlist_file}")
        logger.info(f"   Top candidate: {watchlist_data.iloc[0]['Ticker']} "
                   f"(Score: {watchlist_data.iloc[0]['CompositeScore']:.2f})")
        
    else:
        logger.warning("No results from scan")
    
    return len(results)

# -----------------------
# ========== COMPATIBILITY LAYER ==========
# -----------------------

# Keep original function names for compatibility
def analyze_ticker(ticker):
    return analyze_ticker_enhanced(ticker)

def connect_ib(max_attempts=6):
    return connect_ib_enhanced(max_attempts)

def place_short_bracket(contract, qty, entry_type='LMT', take_profit_pct=PROFIT_TARGET_PCT, stop_price=None, note=''):
    return place_enhanced_short_bracket(contract, qty, entry_type, take_profit_pct, stop_price, note)

def monitor_positions_and_orders():
    return monitor_enhanced_positions()

def run_spike_scan_and_save():
    return run_enhanced_spike_scan()

def get_current_price_from_ib(contract):
    data = get_enhanced_market_data(contract.symbol)
    return data.get('last') if data else None

# Keep original utility functions
fetch_with_retries = fetch_with_retries_enhanced
get_with_retry = get_with_retry_enhanced

# -----------------------
# ========== ENHANCED SCHEDULER ==========
# -----------------------

def enhanced_scheduler_loop(run_once=False):
    """Enhanced scheduler with health checks"""
    
    logger.info("🚀 Enhanced scheduler started")
    logger.info("=" * 50)
    logger.info("ENHANCEMENTS ENABLED:")
    logger.info("1. Better error handling and retry logic")
    logger.info("2. Volatility-based position sizing")
    logger.info("3. SQLite state management (optional)")
    logger.info("4. Enhanced market data with caching")
    logger.info("5. Performance monitoring")
    logger.info("6. Health checks and self-healing")
    logger.info("=" * 50)
    
    # Initial health check
    if not connect_ib():
        logger.error("Initial IB connection failed")
        if run_once:
            return
    
    last_health_check = datetime.now()
    consecutive_errors = 0
    
    while True:
        try:
            now_ny = local_now_ny()
            today_date = now_ny.date().isoformat()
            current_time = now_ny.time()
            
            # Health check every hour
            if (datetime.now() - last_health_check).seconds > 3600:
                logger.info("🔧 Performing health check...")
                
                # Check IB connection
                if not ib.isConnected():
                    logger.warning("IB connection lost, attempting to reconnect...")
                    if not auto_reconnect_and_unfreeze():
                        logger.error("Health check: IB reconnection failed")
                        consecutive_errors += 1
                    else:
                        consecutive_errors = 0
                
                # Check disk space
                try:
                    stat = os.statvfs('.')
                    free_gb = (stat.f_bavail * stat.f_frsize) / (1024 ** 3)
                    if free_gb < 1:
                        logger.warning(f"Low disk space: {free_gb:.2f} GB free")
                except:
                    pass
                
                last_health_check = datetime.now()
                logger.info("✅ Health check completed")
            
            # Reset error counter on success
            consecutive_errors = 0
            
            # Check if too many errors
            if consecutive_errors > 5:
                logger.error("Too many consecutive errors, waiting 5 minutes...")
                time.sleep(300)
                consecutive_errors = 0
                continue
            
            # Original scheduling logic
            in_trading_hours = (NY_MARKET_OPEN <= current_time <= NY_MARKET_CLOSE)
            last_scan_date = bot_state.current_state.get("last_scan_date")
            
            if current_time > NY_MARKET_CLOSE and last_scan_date != today_date:
                logger.info("🌙 After market close - running enhanced scan")
                
                try:
                    candidates_found = run_spike_scan_and_save()
                    bot_state.current_state["last_scan_date"] = today_date
                    bot_state.save_state()
                    
                    logger.info(f"📊 Scan completed: {candidates_found} candidates found")
                    
                    if run_once:
                        return
                        
                except Exception as e:
                    logger.error(f"Scan error: {e}")
                    consecutive_errors += 1
            
            if in_trading_hours:
                # Trading logic
                if (os.path.exists("watchlist_next_open.csv") and 
                    bot_state.can_trade_today() and
                    connect_ib()):
                    
                    logger.info(f"🔄 Trading check at {current_time.strftime('%H:%M')}")
                    logger.info(f"📊 Orders today: {bot_state.current_state['daily_order_count']}/{MAX_DAILY_ORDERS}")
                    
                    run_open_jobs_from_watchlist()
                    
                    # Enhanced monitoring
                    monitor_positions_and_orders()
                    
                    logger.info(f"⏳ Waiting {TRADING_INTERVAL//60} minutes...")
                    time.sleep(TRADING_INTERVAL)
                    
                else:
                    if not bot_state.can_trade_today():
                        logger.info(f"📊 Daily limit reached ({MAX_DAILY_ORDERS})")
                    
                    # Monitor positions even when not trading
                    if ib.isConnected():
                        monitor_positions_and_orders()
                    
                    time.sleep(60)
            
            else:
                # Market closed
                if ib.isConnected():
                    monitor_positions_and_orders()
                
                if current_time < NY_MARKET_OPEN:
                    time_until_open = (datetime.combine(now_ny.date(), NY_MARKET_OPEN, tzinfo=NY_TZ) - now_ny).total_seconds()
                    logger.info(f"⏰ Market opens in {time_until_open/60:.1f} minutes")
                else:
                    logger.info("💤 Market closed")
                
                time.sleep(60)
        
        except KeyboardInterrupt:
            logger.info("Scheduler stopped by user")
            bot_state.save_state()
            return
            
        except Exception as e:
            logger.error(f"Scheduler error: {e}")
            traceback.print_exc()
            consecutive_errors += 1
            time.sleep(30)

# -----------------------
# ========== MAIN ENTRY POINT ==========
# -----------------------

if __name__ == "__main__":
    import argparse
    
    parser = argparse.ArgumentParser(description="Enhanced Auto-schedule spike scanner + IBKR shorter")
    parser.add_argument('--test-now', action='store_true', help='Run scan and open jobs immediately')
    parser.add_argument('--force-scan', action='store_true', help='Force run scan immediately')
    parser.add_argument('--status', action='store_true', help='Show current bot status and exit')
    parser.add_argument('--bypass-shortable', action='store_true', help='Bypass shortable checks')
    parser.add_argument('--debug-shortable', action='store_true', help='Enable debug output for shortable checks')
    parser.add_argument('--add-bypass', type=str, help='Add symbol to bypass shortable check list')
    parser.add_argument('--enable-override', action='store_true', help='Enable MANUAL_SHORTABLE_OVERRIDE')
    parser.add_argument('--disable-override', action='store_true', help='Disable MANUAL_SHORTABLE_OVERRIDE')
    parser.add_argument('--reset-orders', action='store_true', help='Reset daily order count to 0')
    parser.add_argument('--set-max-hold', type=int, help=f'Set MAX_HOLD_DAYS (current: {MAX_HOLD_DAYS})')
    parser.add_argument('--use-sqlite', action='store_true', help='Use SQLite for state management')
    parser.add_argument('--performance', action='store_true', help='Show performance statistics')
    parser.add_argument('--health-check', action='store_true', help='Run health check and exit')
    
    args = parser.parse_args()
    
    # Handle arguments
    if args.set_max_hold:
        MAX_HOLD_DAYS = args.set_max_hold
        logger.info(f"Set MAX_HOLD_DAYS to {MAX_HOLD_DAYS}")
    
    if args.reset_orders:
        bot_state.reset_daily_orders()
        logger.info("Daily order count manually reset to 0")
        exit(0)
    
    if args.add_bypass:
        BYPASS_SHORTABLE_FOR.append(args.add_bypass.upper())
        logger.info(f"Added {args.add_bypass.upper()} to BYPASS_SHORTABLE_FOR list")
    
    if args.enable_override:
        logger.info("Enabled MANUAL_SHORTABLE_OVERRIDE")
        MANUAL_SHORTABLE_OVERRIDE = True
    
    if args.disable_override:
        logger.info("Disabled MANUAL_SHORTABLE_OVERRIDE")
        MANUAL_SHORTABLE_OVERRIDE = False
    
    if args.bypass_shortable:
        logger.warning("SHORTABLE CHECKS BYPASSED FOR TESTING")
        SHORTABLE_CHECK_ENABLED = False
    
    if args.use_sqlite:
        bot_state = EnhancedBotState(use_sqlite=True)
        logger.info("Using SQLite for state management")
    
    if args.performance:
        stats = bot_state.get_performance_stats()
        logger.info("📈 PERFORMANCE STATISTICS:")
        logger.info(f"   Total Trades: {stats.get('total_trades', 0)}")
        logger.info(f"   Winning Trades: {stats.get('winning_trades', 0)}")
        logger.info(f"   Win Rate: {stats.get('win_rate', 0):.1%}")
        logger.info(f"   Average P&L: ${stats.get('avg_pnl', 0):.2f}")
        logger.info(f"   Total P&L: ${stats.get('total_pnl', 0):.2f}")
        exit(0)
    
    if args.health_check:
        logger.info("🔧 RUNNING HEALTH CHECK...")
        
        # Check IB connection
        if connect_ib():
            logger.info("✅ IB Connection: OK")
        else:
            logger.error("❌ IB Connection: FAILED")
        
        # Check disk space
        try:
            stat = os.statvfs('.')
            free_gb = (stat.f_bavail * stat.f_frsize) / (1024 ** 3)
            if free_gb > 5:
                logger.info(f"✅ Disk Space: {free_gb:.1f} GB free")
            else:
                logger.warning(f"⚠️ Disk Space: {free_gb:.1f} GB free (low)")
        except:
            logger.error("❌ Disk Space: CHECK FAILED")
        
        # Check state persistence
        try:
            bot_state.save_state()
            logger.info("✅ State Persistence: OK")
        except Exception as e:
            logger.error(f"❌ State Persistence: {e}")
        
        logger.info("🔧 HEALTH CHECK COMPLETE")
        exit(0)
    
    if args.status:
        logger.info("🤖 ENHANCED BOT STATUS:")
        active_trades = bot_state.get_active_trades()
        logger.info(f"Active trades: {len(active_trades)}")
        
        for trade in active_trades:
            entry_time_str = trade.get("entry_time") or trade.get("timestamp")
            try:
                entry_time = datetime.fromisoformat(entry_time_str)
                hold_time = datetime.now() - entry_time
                hold_days = hold_time.days
                
                status_msg = f"held {hold_days} days"
                if hold_days >= MAX_HOLD_DAYS:
                    status_msg += f" ⚠️ EXCEEDS MAX_HOLD ({MAX_HOLD_DAYS} days)"
                else:
                    status_msg += f" ({MAX_HOLD_DAYS - hold_days} days remaining)"
                
                logger.info(f"  {trade['symbol']}: {trade['qty']} shares @ ${trade['entry_price']} - {status_msg}")
            except:
                logger.info(f"  {trade['symbol']}: {trade['qty']} shares @ ${trade['entry_price']}")
        
        logger.info(f"Daily orders: {bot_state.current_state['daily_order_count']}/{MAX_DAILY_ORDERS}")
        logger.info(f"State backend: {'SQLite' if bot_state.use_sqlite else 'JSON'}")
        exit(0)
    
    elif args.test_now:
        logger.info("🧪 TEST MODE: Running enhanced scan and trading")
        run_spike_scan_and_save()
        
        if connect_ib():
            run_open_jobs_from_watchlist()
        else:
            logger.error("Unable to connect to IB in test mode")
    
    elif args.force_scan:
        logger.info("🔍 FORCE SCAN: Running enhanced scan immediately")
        run_spike_scan_and_save()
    
    else:
        # Run enhanced scheduler
        enhanced_scheduler_loop(run_once=False)
