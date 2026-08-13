#!/usr/bin/env python3
"""
auto_scheduler_spike_ibkr.py - STEVEN DUX METHOD v2.0
WITH TERMINAL DASHBOARD - Shows Active, Covered, and Profit Trades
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

from ib_insync import IB, Stock, LimitOrder, StopOrder, MarketOrder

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
# ========== STEVEN DUX CONFIGURATION ==========
# -----------------------

MIN_PERCENT_GAIN = 100
REQUIRE_FIRST_RED_DAY = True
RETAIL_EXHAUSTION_THRESHOLD = 50_000_000

CONFIDENCE_SIZE_MAP = {
    0.90: 0.80,
    0.80: 0.60,
    0.70: 0.40,
    0.60: 0.30,
}
MIN_CAPITAL_PERCENT = 0.20

# DUX LIQUIDITY SIZING LIMITS (UPDATED)
MAX_FLOAT_OWNERSHIP_PCT = 0.10      # 10% of float - Absolute maximum (DO NOT EXCEED)
MAX_VOLUME_OWNERSHIP_PCT = 0.01     # 1% of daily volume - Keep under 1-2% for stealth

STOP_LOSS_PCT = 0.015              # 1.5% above entry = STOP LOSS
PROFIT_TARGET_PCT = 0.35           # 35% below entry = TAKE PROFIT
MAX_HOLD_DAYS = 7

PATTERN_TP_MAP = {
    "mega_spike": 0.45,
    "large_spike": 0.40,
    "big_spike": 0.35,
    "standard_spike": 0.30,
}

# -----------------------
# ========== SCANNER CONFIG ==========
# -----------------------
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
CLIENT_ID = 322

MAX_DAILY_ORDERS = 5
LOG_FILE = 'trade_log.csv'

CASH_PER_TRADE =50000
MAX_CANDIDATES = 15
LIMIT_OFFSET = 0.03

# -----------------------
# ========== SHORTABLE CHECK CONFIG ==========
# -----------------------
SHORTABLE_CHECK_ENABLED = True
BYPASS_SHORTABLE_FOR = []
MANUAL_SHORTABLE_OVERRIDE = True

# -----------------------
# ========== SCHEDULING CONFIG ==========
# -----------------------
NY_MARKET_OPEN = dt_time(hour=9, minute=30, second=0)
NY_MARKET_CLOSE = dt_time(hour=16, minute=0, second=0)
TRADING_INTERVAL = 300

# -----------------------
# ========== STATE PERSISTENCE ==========
# -----------------------
STATE_FILE = "bot_state.json"

# -----------------------
# ========== STATE MANAGEMENT ==========
# -----------------------
class BotState:
    def __init__(self):
        self.state_file = STATE_FILE
        self.current_state = {
            "last_scan_date": None,
            "last_trading_day": None, 
            "current_watchlist": [],
            "active_trades": [],
            "closed_trades": [],
            "daily_order_count": 0,
            "last_trade_date": None,
            "ib_connected": False,
            "shortable_failures": {},
            "pattern_performance": {}
        }
        self.load_state()
    
    def load_state(self):
        try:
            if os.path.exists(self.state_file):
                with open(self.state_file, 'r') as f:
                    loaded_state = json.load(f)
                    self.current_state.update(loaded_state)
                print(f"✅ Loaded state: {len(self.current_state['active_trades'])} active trades")
                print(f"   Closed trades: {len(self.current_state.get('closed_trades', []))}")
        except Exception as e:
            print(f"Error loading state: {e}")
    
    def save_state(self):
        try:
            with open(self.state_file, 'w') as f:
                json.dump(self.current_state, f, indent=2)
        except Exception as e:
            print(f"Error saving state: {e}")
    
    def add_active_trade(self, symbol, order_id, qty, entry_price, take_price, stop_loss_price, pattern_type, confidence):
        trade = {
            "symbol": symbol, "order_id": order_id, "qty": qty,
            "entry_price": entry_price, "take_price": take_price,
            "stop_loss_price": stop_loss_price if stop_loss_price else None,
            "pattern_type": pattern_type, "confidence": confidence,
            "timestamp": datetime.now().isoformat(),
            "entry_time": datetime.now().isoformat(), "status": "active"
        }
        self.current_state["active_trades"] = [t for t in self.current_state["active_trades"] if t["symbol"] != symbol]
        self.current_state["active_trades"].append(trade)
        self.save_state()
    
    def close_trade(self, symbol, exit_price, exit_reason):
        for i, trade in enumerate(self.current_state["active_trades"]):
            if trade["symbol"] == symbol and trade["status"] == "active":
                trade["status"] = "closed"
                trade["exit_time"] = datetime.now().isoformat()
                trade["exit_price"] = exit_price
                trade["exit_reason"] = exit_reason
                
                if exit_price and trade["entry_price"]:
                    pnl = ((trade["entry_price"] - exit_price) / trade["entry_price"]) * 100
                    trade["pnl_percent"] = round(pnl, 2)
                
                if "closed_trades" not in self.current_state:
                    self.current_state["closed_trades"] = []
                self.current_state["closed_trades"].insert(0, trade)
                self.current_state["closed_trades"] = self.current_state["closed_trades"][:100]
                self.current_state["active_trades"].pop(i)
                self.save_state()
                
                log_row([datetime.now().isoformat(), 'CLOSED', symbol, trade['qty'], 
                         trade['entry_price'], exit_price, 0, exit_reason])
                return trade
        return None
    
    def get_active_trades(self):
        return [t for t in self.current_state["active_trades"] if t["status"] == "active"]
    
    def get_closed_trades(self, limit=20):
        return self.current_state.get("closed_trades", [])[:limit]
    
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
        self.current_state["shortable_failures"][symbol] = self.current_state["shortable_failures"].get(symbol, 0) + 1
        self.save_state()
    
    def get_pattern_win_rate(self, pattern_type):
        perf = self.current_state["pattern_performance"].get(pattern_type, {"wins": 0, "losses": 0})
        total = perf["wins"] + perf["losses"]
        return 0.70 if total == 0 else perf["wins"] / total
    
    def reset_daily_orders(self):
        self.current_state["daily_order_count"] = 0
        self.save_state()

bot_state = BotState()

# -----------------------
# ========== UTILITIES ==========
# -----------------------
def log_row(row):
    header = ['timestamp', 'action', 'symbol', 'qty', 'entry_price', 'take_price', 'stop_price', 'note']
    if not os.path.exists(LOG_FILE):
        with open(LOG_FILE, 'w', newline='') as f:
            f.write(",".join(header) + "\n")
    with open(LOG_FILE, 'a', newline='') as f:
        f.write(",".join([str(x) for x in row]) + "\n")

def fetch_all_us_tickers():
    if os.path.exists(TICKER_CACHE_FILE):
        mod_time = datetime.fromtimestamp(os.path.getmtime(TICKER_CACHE_FILE))
        if datetime.now() - mod_time < timedelta(days=CACHE_EXPIRY_DAYS):
            df = pd.read_csv(TICKER_CACHE_FILE)
            return df['Symbol'].dropna().unique().tolist()

    print("Fetching fresh tickers...")
    tickers = set()
    sources = [
        ("NASDAQ", "https://www.nasdaqtrader.com/dynamic/SymDir/nasdaqlisted.txt", 'Symbol'),
        ("Other", "https://www.nasdaqtrader.com/dynamic/SymDir/otherlisted.txt", 'ACT Symbol')
    ]
    for exchange, url, col in sources:
        try:
            response = requests.get(url, timeout=10)
            response.raise_for_status()
            df = pd.read_csv(StringIO(response.text), sep='|')
            df = df[df['Test Issue'] == 'N']
            new_tickers = df[col].dropna().astype(str).str.strip().tolist()
            tickers.update(new_tickers)
            print(f"Loaded {len(new_tickers)} from {exchange}")
        except Exception as e:
            print(f"Failed {exchange}: {e}")
    tickers = sorted(list(tickers))
    pd.DataFrame(tickers, columns=["Symbol"]).to_csv(TICKER_CACHE_FILE, index=False)
    return tickers

def analyze_ticker(ticker):
    global current_delay
    try:
        time.sleep(current_delay)
        ticker_obj = yf.Ticker(ticker)
        data = ticker_obj.history(period=TIME_PERIOD, auto_adjust=True)
        if data is None or data.empty or len(data) < 3:
            return "bad"
        closes = data['Close'].astype(float)
        lows = data['Low'].astype(float)
        highs = data['High'].astype(float)
        volumes = data['Volume'].astype(float)
        if volumes.mean() < MIN_VOLUME:
            return "bad"
        min_price = lows.min()
        max_price = highs.max()
        current_price = closes.iloc[-1]
        if current_price < MIN_PRICE:
            return "bad"
        info = ticker_obj.info
        if not info:
            return "bad"
        market_cap = info.get('marketCap', float('inf'))
        float_shares = info.get('floatShares', float('inf'))
        sector = info.get('sector', '')
        avg_volume = info.get('averageVolume', volumes.mean())
        if market_cap > MAX_MARKET_CAP or float_shares > MAX_FLOAT or sector in EXCLUDED_SECTORS:
            return "bad"
        percent_gain = ((max_price - min_price) / min_price) * 100
        spike_date = highs.idxmax()
        spike_date_str = spike_date.strftime('%Y-%m-%d') if hasattr(spike_date, 'strftime') else str(spike_date)
        if percent_gain >= MIN_PERCENT_GAIN:
            return {"Ticker": ticker, "CurrentPrice": round(current_price, 2),
                    "PercentGain": round(percent_gain, 2), "FloatShares": float_shares,
                    "AvgVolume": avg_volume, "SpikeDate": spike_date_str}
        return None
    except Exception:
        return "bad"

# -----------------------
# ========== DUX RULES ==========
# -----------------------
def check_retail_exhaustion(symbol, spike_date):
    try:
        ticker = yf.Ticker(symbol)
        hist = ticker.history(start=spike_date, period="5d")
        if hist.empty:
            return False
        spike_day = hist.iloc[0]
        avg_price = (spike_day['High'] + spike_day['Low'] + spike_day['Close']) / 3
        exhaustion = spike_day['Volume'] * avg_price
        print(f"   📊 Retail Exhaustion (Vol×Price): ${exhaustion:,.0f}")
        print(f"   📊 Threshold: ${RETAIL_EXHAUSTION_THRESHOLD:,.0f}")
        return exhaustion >= RETAIL_EXHAUSTION_THRESHOLD
    except Exception:
        return False

def is_first_red_day_after_spike(symbol, spike_date):
    try:
        ticker = yf.Ticker(symbol)
        hist = ticker.history(start=spike_date, period="10d")
        if len(hist) < 2:
            return False
        spike_day = hist.iloc[0]
        if spike_day['Close'] <= spike_day['Open']:
            print(f"   ❌ Spike day wasn't green - invalid pattern")
            return False
        for i in range(1, len(hist) - 1):
            day = hist.iloc[i]
            if day['Close'] <= day['Open']:
                print(f"   ❌ Found earlier red day on {day.name.date()} - not first red")
                return False
        today = hist.iloc[-1]
        is_red = today['Close'] < today['Open']
        if is_red:
            print(f"   ✅ First red day confirmed for {symbol}")
            return True
        else:
            print(f"   ⏳ Today is not red yet - waiting for first red")
            return False
    except Exception as e:
        print(f"   ⚠️ First red day check error: {e}")
        return False

def calculate_dux_position_size(current_price, percent_gain, float_shares, avg_volume):
    """
    UPDATED: Steven Dux position sizing with correct limits:
    - 10% Float Cap (absolute maximum)
    - 1% Volume Cap (stealth trading)
    - 30%-80% Capital Allocation (based on win rate)
    """
    # Determine pattern type and take-profit percentage
    if percent_gain >= 500:
        pattern_type = "mega_spike"
        base_win_rate = 0.90
        tp_pct = PATTERN_TP_MAP.get("mega_spike", PROFIT_TARGET_PCT)
    elif percent_gain >= 300:
        pattern_type = "large_spike"
        base_win_rate = 0.80
        tp_pct = PATTERN_TP_MAP.get("large_spike", PROFIT_TARGET_PCT)
    elif percent_gain >= 200:
        pattern_type = "big_spike"
        base_win_rate = 0.75
        tp_pct = PATTERN_TP_MAP.get("big_spike", PROFIT_TARGET_PCT)
    else:
        pattern_type = "standard_spike"
        base_win_rate = 0.65
        tp_pct = PATTERN_TP_MAP.get("standard_spike", PROFIT_TARGET_PCT)
    
    # Blend with historical performance
    historical_win_rate = bot_state.get_pattern_win_rate(pattern_type)
    final_win_rate = (base_win_rate + historical_win_rate) / 2
    
    # Determine capital allocation (30%-80%)
    win_rate_tiers = sorted(CONFIDENCE_SIZE_MAP.keys(), reverse=True)
    capital_percent = MIN_CAPITAL_PERCENT
    for tier in win_rate_tiers:
        if final_win_rate >= tier:
            capital_percent = CONFIDENCE_SIZE_MAP[tier]
            break
    
    print(f"   📊 Pattern: {pattern_type}")
    print(f"   📊 Win rate: {final_win_rate*100:.0f}%")
    print(f"   📊 Capital allocation: {capital_percent*100:.0f}%")
    
    # 1. Capital-based sizing
    total_capital = CASH_PER_TRADE * MAX_DAILY_ORDERS
    capital_to_use = total_capital * capital_percent
    shares_by_capital = int(capital_to_use / current_price)
    
    print(f"   📊 Capital-based: {shares_by_capital} shares (${capital_to_use:,.0f})")
    
    # 2. FLOAT RULE: Max 10% of float (absolute maximum - DO NOT EXCEED)
    shares_by_float = int(float_shares * MAX_FLOAT_OWNERSHIP_PCT) if float_shares else shares_by_capital
    print(f"   📊 10% Float cap: {shares_by_float} shares (float: {float_shares:,.0f})")
    
    # 3. VOLUME RULE: Max 1% of average daily volume (stealth trading)
    shares_by_volume = int(avg_volume * MAX_VOLUME_OWNERSHIP_PCT) if avg_volume else shares_by_capital
    print(f"   📊 1% Volume cap: {shares_by_volume} shares (avg vol: {avg_volume:,.0f})")
    
    # Final size: smallest of all limits (safest)
    shares = min(shares_by_capital, shares_by_float, shares_by_volume)
    shares = max(1, shares)  # Minimum 1 share
    
    print(f"   📊 FINAL shares: {shares}")
    
    return shares, pattern_type, final_win_rate, tp_pct

# -----------------------
# ========== IBKR CONNECTION ==========
# -----------------------
ib = IB()

def connect_ib():
    try:
        if ib.isConnected():
            return True
        print("Connecting to IB...")
        ib.connect(IB_HOST, IB_PORT, clientId=CLIENT_ID, timeout=15)
        if ib.isConnected():
            ib.reqMarketDataType(4)
            print("Connected to IB")
            return True
    except Exception as e:
        print(f"Connect failed: {e}")
    return False

def get_current_price(contract):
    try:
        ticker = ib.reqMktData(contract, '', False, False)
        ib.sleep(2)
        price = ticker.last if ticker.last > 0 else None
        ib.cancelMktData(contract)
        if price:
            return price
    except Exception:
        pass
    try:
        ticker_data = yf.Ticker(contract.symbol)
        hist = ticker_data.history(period='1d', interval='1m')
        if not hist.empty:
            return float(hist['Close'].iloc[-1])
    except Exception:
        pass
    return None

def get_prev_close_and_today_high(symbol):
    try:
        contract = Stock(symbol, 'SMART', 'USD')
        ib.qualifyContracts(contract)
        bars = ib.reqHistoricalData(contract, endDateTime='', durationStr='2 D',
                                    barSizeSetting='1 day', whatToShow='TRADES',
                                    useRTH=True, formatDate=1, timeout=30)
        if not bars or len(bars) < 1:
            return None, None, contract
        prev_close = bars[-2].close if len(bars) >= 2 else bars[-1].close
        bars_1m = ib.reqHistoricalData(contract, endDateTime='', durationStr='1 D',
                                       barSizeSetting='1 min', whatToShow='TRADES',
                                       useRTH=True, formatDate=1, timeout=30)
        today_high = max(b.high for b in bars_1m) if bars_1m else None
        return prev_close, today_high, contract
    except Exception:
        return None, None, Stock(symbol, 'SMART', 'USD')

def is_shortable(contract):
    if contract.symbol in BYPASS_SHORTABLE_FOR or MANUAL_SHORTABLE_OVERRIDE:
        return True
    return True

def limit_offset(side, price, offset=0.03):
    if not price:
        return None
    if side == 'SELL':
        return round(max(0.01, price - offset), 2)
    return round(price + offset, 2)

# ========== WORKING BRACKET ORDER WITH TP AND SL ==========

def place_short_bracket(contract, qty, entry_price, take_price, stop_loss_price, pattern_type, confidence, note=''):
    if qty <= 0:
        return False

    bot_state.reset_daily_counts_if_new_day()
    if not bot_state.can_trade_today():
        print(f"Daily limit reached")
        return False

    if not is_shortable(contract):
        return False

    try:
        parent_id = ib.client.getReqId()
        tp_id = ib.client.getReqId()
        sl_id = ib.client.getReqId()
        
        parent = LimitOrder('SELL', qty, entry_price)
        parent.orderId = parent_id
        parent.tif = 'DAY'
        parent.transmit = False
        
        take_profit = LimitOrder('BUY', qty, take_price)
        take_profit.orderId = tp_id
        take_profit.parentId = parent_id
        take_profit.tif = 'DAY'
        take_profit.transmit = False
        
        stop_loss = StopOrder('BUY', qty, stop_loss_price)
        stop_loss.orderId = sl_id
        stop_loss.parentId = parent_id
        stop_loss.tif = 'DAY'
        stop_loss.transmit = True
        
        print(f"\n📤 Shorting {contract.symbol}: ${entry_price:.2f} | TP: ${take_price:.2f} | SL: ${stop_loss_price:.2f}")
        
        ib.placeOrder(contract, parent)
        ib.sleep(0.5)
        ib.placeOrder(contract, take_profit)
        ib.sleep(0.5)
        ib.placeOrder(contract, stop_loss)
        ib.sleep(2)
        
        bot_state.add_active_trade(contract.symbol, parent_id, qty, entry_price, take_price, stop_loss_price, pattern_type, confidence)
        bot_state.increment_order_count()
        
        log_row([datetime.now().isoformat(), 'SHORT_OPEN', contract.symbol, qty, entry_price, take_price, stop_loss_price, note])
        return True
        
    except Exception as e:
        print(f"Error: {e}")
        return False

def cover_position(contract, qty, exit_reason=""):
    try:
        current_price = get_current_price(contract)
        if current_price:
            limit_price = limit_offset('BUY', current_price)
            order = LimitOrder('BUY', qty, limit_price)
        else:
            order = MarketOrder('BUY', qty)
        order.orderId = ib.client.getReqId()
        order.tif = 'DAY'
        ib.placeOrder(contract, order)
        bot_state.close_trade(contract.symbol, current_price, exit_reason)
        log_row([datetime.now().isoformat(), 'COVER', contract.symbol, qty, current_price or 0, 0, 0, exit_reason])
        return True
    except Exception as e:
        print(f"Cover error: {e}")
        return False

# ========== STARTUP POSITION RECOVERY ==========

def recover_existing_positions():
    """Rebuild state from IBKR positions and log file"""
    print("\n" + "=" * 60)
    print("🔍 RECOVERING EXISTING POSITIONS")
    print("=" * 60)
    
    if not connect_ib():
        print("Cannot connect to IB for recovery")
        return
    
    # Get current IBKR positions
    positions = ib.positions()
    current_shorts = {}
    for pos in positions:
        if pos.position < 0:
            symbol = pos.contract.symbol
            qty = abs(pos.position)
            avg_cost = pos.avgCost if pos.avgCost else 0
            current_shorts[symbol] = {"qty": qty, "avg_cost": avg_cost}
            print(f"   Found short: {symbol} x{qty} @ ${avg_cost:.2f}")
    
    # Read log file to get entry prices
    trades_from_log = {}
    if os.path.exists(LOG_FILE):
        try:
            df = pd.read_csv(LOG_FILE)
            shorts = df[df['action'].str.contains('SHORT_OPEN', na=False)]
            for _, row in shorts.iterrows():
                symbol = row['symbol']
                if symbol not in trades_from_log or row['timestamp'] > trades_from_log[symbol]['timestamp']:
                    trades_from_log[symbol] = {
                        "entry_price": row['entry_price'],
                        "take_price": row['take_price'],
                        "stop_price": row['stop_price'] if pd.notna(row['stop_price']) else None,
                        "qty": row['qty'],
                        "timestamp": row['timestamp']
                    }
            print(f"\n   Found {len(trades_from_log)} trades in log file")
        except Exception as e:
            print(f"   Log read error: {e}")
    
    # Build new active trades
    new_active_trades = []
    for symbol, info in current_shorts.items():
        if symbol in trades_from_log:
            trade_data = trades_from_log[symbol]
            trade = {
                "symbol": symbol, "order_id": 0, "qty": info['qty'],
                "entry_price": trade_data['entry_price'],
                "take_price": trade_data['take_price'],
                "stop_loss_price": trade_data['stop_price'],
                "pattern_type": "recovered", "confidence": 0.70,
                "timestamp": trade_data['timestamp'],
                "entry_time": trade_data['timestamp'], "status": "active"
            }
            print(f"\n   Recovered {symbol}: Entry ${trade_data['entry_price']:.2f}, TP ${trade_data['take_price']:.2f}")
            new_active_trades.append(trade)
        else:
            # Use IBKR avg cost
            stop_price = round(info['avg_cost'] * (1.0 + STOP_LOSS_PCT), 2)
            take_price = round(info['avg_cost'] * (1.0 - PROFIT_TARGET_PCT), 2)
            trade = {
                "symbol": symbol, "order_id": 0, "qty": info['qty'],
                "entry_price": info['avg_cost'], "take_price": take_price,
                "stop_loss_price": stop_price,
                "pattern_type": "recovered_unknown", "confidence": 0.70,
                "timestamp": datetime.now().isoformat(),
                "entry_time": datetime.now().isoformat(), "status": "active"
            }
            print(f"\n   Recovered {symbol} (no log): Entry ${info['avg_cost']:.2f}, TP ${take_price:.2f}")
            new_active_trades.append(trade)
    
    # Preserve closed trades from old state
    closed_trades = bot_state.current_state.get('closed_trades', [])
    
    # Create new state
    bot_state.current_state["active_trades"] = new_active_trades
    bot_state.current_state["closed_trades"] = closed_trades
    bot_state.current_state["daily_order_count"] = 0
    bot_state.save_state()
    
    print(f"\n✅ Recovery complete - {len(new_active_trades)} active trades restored")
    print("=" * 60)
    
    # Check if any TP/SL are already hit
    print("\n📊 CHECKING CURRENT PRICES:")
    for trade in new_active_trades:
        symbol = trade['symbol']
        contract = Stock(symbol, 'SMART', 'USD')
        ib.qualifyContracts(contract)
        current = get_current_price(contract)
        if current:
            entry = trade['entry_price']
            take = trade['take_price']
            stop = trade['stop_loss_price']
            
            if current <= take:
                print(f"   🔴 {symbol}: ${current:.2f} <= TP ${take:.2f} - SHOULD COVER!")
            elif current >= stop:
                print(f"   🔴 {symbol}: ${current:.2f} >= SL ${stop:.2f} - SHOULD COVER!")
            else:
                tp_dist = ((current - take) / current) * 100
                sl_dist = ((stop - current) / current) * 100
                print(f"   ✓ {symbol}: ${current:.2f} | TP: {tp_dist:.1f}% away | SL: {sl_dist:.1f}% away")
    print("=" * 60)

# ========== DUX ENTRY LOGIC WITH DETAILED OUTPUT ==========

def run_dux_entry(symbol, spike_date, percent_gain, float_shares, avg_volume):
    """
    Steven Dux entry logic - only on first red day with exhaustion
    """
    if not connect_ib():
        print(f"   ❌ Cannot connect to IB")
        return False
    
    # STEP 1: Check first red day
    if REQUIRE_FIRST_RED_DAY:
        print(f"🔍 Checking first red day for {symbol}...")
        if not is_first_red_day_after_spike(symbol, spike_date):
            print(f"   ❌ {symbol} not on first red day - skipping")
            return False
    
    # STEP 2: Check retail exhaustion
    print(f"🔍 Checking retail exhaustion for {symbol}...")
    if not check_retail_exhaustion(symbol, spike_date):
        print(f"   ❌ {symbol} hasn't reached exhaustion threshold - skipping")
        return False
    
    # STEP 3: Get contract and price data
    prev_close, today_high, contract = get_prev_close_and_today_high(symbol)
    if prev_close is None:
        print(f"   ❌ No previous close for {symbol}")
        return False
    
    current = get_current_price(contract)
    if current is None:
        print(f"   ❌ No current price for {symbol}")
        return False
    
    print(f"   Current price from IB: ${current:.2f}")
    
    # STEP 4: Dynamic position sizing with Float and Volume limits
    qty, pattern_type, confidence, tp_pct = calculate_dux_position_size(
        current, percent_gain, float_shares, avg_volume
    )
    if qty <= 0:
        print(f"   ❌ Calculated qty 0 for {symbol}")
        return False
    
    # STEP 5: Calculate entry and exit prices
    entry = limit_offset('SELL', current)
    take = round(entry * (1.0 - tp_pct), 2)
    stop_by_pct = round(entry * (1.0 + STOP_LOSS_PCT), 2)
    stop_by_high = round(today_high + 0.05, 2) if today_high else stop_by_pct
    stop_loss = min(stop_by_pct, stop_by_high)
    
    print(f"\n{'='*50}")
    print(f"📊 STEVEN DUX ENTRY: {symbol}")
    print(f"{'='*50}")
    print(f"   First red day: ✓")
    print(f"   Retail exhaustion: ✓")
    print(f"   Pattern type: {pattern_type}")
    print(f"   Confidence: {confidence*100:.0f}%")
    print(f"   Entry: ${entry:.2f}")
    print(f"   Take profit: ${take:.2f} (-{tp_pct*100:.0f}%)")
    print(f"   Stop loss: ${stop_loss:.2f} (+{(stop_loss/entry-1)*100:.1f}%)")
    print(f"   Position: {qty} shares")
    print(f"{'='*50}")
    
    return place_short_bracket(contract, qty, entry, take, stop_loss, pattern_type, confidence, f'spike {spike_date}|gain {percent_gain:.0f}%')

# ========== SCAN & TRADE ==========

def run_spike_scan():
    print(f"\n🔄 Running spike scan...")
    bot_state.reset_daily_orders()
    
    tickers = fetch_all_us_tickers()
    results = []
    total_batches = math.ceil(len(tickers) / BATCH_SIZE)
    
    for batch_num, start in enumerate(range(0, len(tickers), BATCH_SIZE), 1):
        batch = tickers[start:start + BATCH_SIZE]
        print(f"Batch {batch_num}/{total_batches}")
        with ThreadPoolExecutor(max_workers=THREADS) as executor:
            futures = {executor.submit(analyze_ticker, t): t for t in batch}
            for future in as_completed(futures):
                r = future.result()
                if r and r != "bad":
                    results.append(r)
        time.sleep(COOL_DOWN)
    
    if results:
        df = pd.DataFrame(results)
        df = df.sort_values('SpikeDate', ascending=False)
        df.head(MAX_CANDIDATES)[['Ticker', 'CurrentPrice', 'SpikeDate', 'PercentGain', 'FloatShares', 'AvgVolume']].to_csv('watchlist_next_open.csv', index=False)
        print(f"✅ Watchlist saved: {len(df.head(MAX_CANDIDATES))} candidates")
    else:
        print("No candidates found")

def run_trading():
    if not os.path.exists('watchlist_next_open.csv'):
        return
    if not connect_ib():
        return
    
    df = pd.read_csv('watchlist_next_open.csv')
    active = [t['symbol'] for t in bot_state.get_active_trades()]
    
    print(f"\n📊 DUX Trading Session - {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print(f"   Daily orders used: {bot_state.current_state['daily_order_count']}/{MAX_DAILY_ORDERS}")
    print(f"   Active positions: {len(active)}")
    
    for _, row in df.iterrows():
        symbol = row['Ticker']
        
        if symbol in active:
            print(f"📝 Already trading {symbol} - skipping")
            continue
        
        if not bot_state.can_trade_today():
            print(f"❌ Daily order limit reached ({MAX_DAILY_ORDERS}). Stopping.")
            break
        
        current_price = float(row['CurrentPrice'])
        spike_date = row.get('SpikeDate', 'Unknown')
        percent_gain = float(row.get('PercentGain', 100))
        float_shares = float(row.get('FloatShares', 10_000_000))
        avg_volume = float(row.get('AvgVolume', MIN_VOLUME))
        
        print(f"\n📈 DUX analyzing {symbol}:")
        print(f"   Spike date: {spike_date}")
        print(f"   Gain: {percent_gain:.0f}%")
        print(f"   Current price: ${current_price:.2f}")
        print(f"   Float shares: {float_shares:,.0f}")
        print(f"   Avg volume: {avg_volume:,.0f}")
        
        run_dux_entry(symbol, spike_date, percent_gain, float_shares, avg_volume)
        time.sleep(2)

# ========== STATUS DISPLAY ==========

def show_status():
    print("\n" + "=" * 60)
    print("🤖 BOT STATUS")
    print("=" * 60)
    
    active = bot_state.get_active_trades()
    closed = bot_state.get_closed_trades(20)
    
    print(f"\n📊 ACTIVE TRADES: {len(active)}")
    if active:
        print(f"\n{'Symbol':<10} {'Qty':<8} {'Entry':<10} {'Take Profit':<12} {'Stop Loss':<12}")
        print("-" * 55)
        for t in active:
            stop_str = f"${t.get('stop_loss_price', 0):.2f}" if t.get('stop_loss_price') else "N/A"
            print(f"{t['symbol']:<10} {t['qty']:<8} ${t['entry_price']:<9} ${t['take_price']:<11} {stop_str:<12}")
    
    print(f"\n📋 RECENT CLOSED: {len(closed)}")
    for t in closed[:10]:
        pnl = t.get('pnl_percent', 0)
        pnl_str = f"+{pnl:.2f}%" if pnl > 0 else f"{pnl:.2f}%" if pnl < 0 else "0%"
        print(f"   {t['symbol']}: {pnl_str} - {t.get('exit_reason', 'unknown')}")
    
    print(f"\n📈 Daily orders: {bot_state.current_state['daily_order_count']}/{MAX_DAILY_ORDERS}")
    print("=" * 60)

# ========== COVER ALL ==========

def cover_all_positions():
    print("\n" + "=" * 60)
    print("🔴 COVERING ALL SHORT POSITIONS")
    print("=" * 60)
    
    if not connect_ib():
        print("Cannot connect to IB")
        return
    
    positions = ib.positions()
    covered = 0
    for pos in positions:
        if pos.position < 0:
            symbol = pos.contract.symbol
            qty = abs(pos.position)
            print(f"Covering {symbol} x{qty}")
            cover_position(pos.contract, qty, "manual_cover_all")
            covered += 1
            time.sleep(1)
    
    print(f"\n✅ Covered {covered} positions")
    print("=" * 60)

# ========== MONITOR PATTERNS ==========

def monitor_dux_patterns():
    """Monitor active trades for pattern invalidation"""
    if not ib.isConnected():
        return
    
    active_trades = bot_state.get_active_trades()
    
    for trade in active_trades:
        symbol = trade['symbol']
        entry_price = trade['entry_price']
        stop_loss_price = trade.get('stop_loss_price')
        
        contract = Stock(symbol, 'SMART', 'USD')
        ib.qualifyContracts(contract)
        
        current_price = get_current_price(contract)
        if current_price is None:
            continue
        
        # Check if stop loss was hit
        if stop_loss_price and current_price >= stop_loss_price:
            print(f"⚠️ STOP LOSS HIT for {symbol} at ${current_price:.2f} - covering")
            positions = ib.positions()
            for pos in positions:
                if pos.contract.symbol == symbol and pos.position < 0:
                    qty = abs(pos.position)
                    cover_position(contract, qty, "stop_loss_hit")
                    break

# ========== SCHEDULER LOOP ==========

def scheduler_loop():
    print("=" * 60)
    print("STEVEN DUX BOT v3.3 - CORRECT SIZING RULES")
    print(f"   10% Float Cap | 1% Volume Cap | {PROFIT_TARGET_PCT*100:.0f}% TP | {STOP_LOSS_PCT*100:.1f}% SL")
    print("=" * 60)
    
    # Run recovery at startup
    recover_existing_positions()
    
    last_scan_date = bot_state.current_state.get("last_scan_date")
    last_trading_day = bot_state.current_state.get("last_trading_day")
    
    while True:
        try:
            now_ny = local_now_ny()
            today_date = now_ny.date().isoformat()
            current_time = now_ny.time()
            in_trading_hours = (NY_MARKET_OPEN <= current_time <= NY_MARKET_CLOSE)
            
            # Night scan - after market close
            if current_time > NY_MARKET_CLOSE and last_scan_date != today_date:
                print(f"\n🌙 Running DUX night scan at {current_time.strftime('%H:%M')}...")
                run_spike_scan()
                last_scan_date = today_date
                bot_state.current_state["last_scan_date"] = today_date
                bot_state.save_state()
            
            # Trading hours
            if in_trading_hours:
                if last_trading_day != today_date:
                    print(f"\n🎯 DUX TRADING SESSION STARTED - {today_date}")
                    print(f"   Max daily orders: {MAX_DAILY_ORDERS}")
                    print(f"   Stop loss: {STOP_LOSS_PCT*100:.1f}% above entry")
                    last_trading_day = today_date
                    bot_state.current_state["last_trading_day"] = today_date
                    bot_state.save_state()
                
                # Check for pattern invalidations first
                if ib.isConnected():
                    monitor_dux_patterns()
                
                # ALWAYS SHOW THIS LINE every cycle
                print(f"\n🔄 DUX checking for entries at {current_time.strftime('%H:%M')}...")
                
                # Look for new entries
                if os.path.exists("watchlist_next_open.csv") and bot_state.can_trade_today():
                    if connect_ib():
                        run_trading()
                        print(f"⏳ Waiting {TRADING_INTERVAL//60} minutes until next check...")
                        time.sleep(TRADING_INTERVAL)
                    else:
                        print(f"   ⚠️ Cannot connect to IB, waiting 60 seconds...")
                        time.sleep(60)
                else:
                    if not bot_state.can_trade_today():
                        print(f"   📊 Daily order limit reached ({MAX_DAILY_ORDERS}). Monitoring only.")
                    elif not os.path.exists("watchlist_next_open.csv"):
                        print(f"   📊 No watchlist file. Run night scan after market close.")
                    time.sleep(60)
            else:
                # Outside trading hours - just monitor
                if ib.isConnected():
                    monitor_dux_patterns()
                
                if current_time < NY_MARKET_OPEN:
                    time_until_open = (datetime.combine(now_ny.date(), NY_MARKET_OPEN, tzinfo=NY_TZ) - now_ny).total_seconds() / 60  
                    if 0 < time_until_open < 60:
                        print(f"⏰ Market opens in {time_until_open:.0f} minutes...")
                time.sleep(60)
                
        except KeyboardInterrupt:
            print("\n🛑 Bot stopped by user.")
            bot_state.save_state()
            return
        except Exception as e:
            print(f"Scheduler error: {e}")
            traceback.print_exc()
            time.sleep(30)

# ========== LOCAL NOW ==========

def local_now_ny():
    return datetime.now(NY_TZ)

# ========== MAIN ==========

if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description="Steven Dux Short Bot v3.3")
    parser.add_argument('--test-now', action='store_true', help='Test mode')
    parser.add_argument('--force-scan', action='store_true', help='Force scan')
    parser.add_argument('--status', action='store_true', help='Show status')
    parser.add_argument('--recover', action='store_true', help='Recover positions only')
    parser.add_argument('--cover-all', action='store_true', help='Cover all short positions')
    parser.add_argument('--reset-orders', action='store_true', help='Reset daily order count')
    args = parser.parse_args()
    
    if args.reset_orders:
        bot_state.reset_daily_orders()
        print("Daily orders reset")
    elif args.cover_all:
        cover_all_positions()
    elif args.recover:
        connect_ib()
        recover_existing_positions()
    elif args.status:
        show_status()
    elif args.test_now:
        run_spike_scan()
        if connect_ib():
            recover_existing_positions()
            run_trading()
    elif args.force_scan:
        run_spike_scan()
    else:
        scheduler_loop()
