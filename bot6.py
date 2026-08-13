#!/usr/bin/env python3
"""
bot6_ema_crossback_fixed.py - NO HARDCODED FALLBACKS

BOT 6 - EMA Crossback Continuation Strategy
Trend continuation bot using 8/21/50 EMA structure.
Integrated with IBKR paper trading.
- Long only strategy
- Requires EMA stack (8 > 21 > 50)
- Price above EMAs with pullback to EMA21
- ATR contraction and volume expansion for entry
- NO hardcoded ticker fallbacks - all data from live sources
"""

import os
import time
import math
import traceback
import requests
import yfinance as yf
import pandas as pd
import numpy as np
import re
from io import StringIO
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor, as_completed
from ib_insync import IB, Stock, LimitOrder, StopOrder

# -----------------------
# CONFIG (adjust as needed)
# -----------------------
# EMA Parameters
EMA_FAST = 8
EMA_MID = 21
EMA_SLOW = 50

# Entry Conditions (RELAXED for better signal detection)
VOLUME_EXPANSION = 1.2           # Volume > 1.2x average (relaxed from 1.5)
ATR_CONTRACTION_PERIOD = 5       # Lookback for ATR contraction
MIN_PRICE = 2.0                  # Minimum stock price
MAX_PRICE = 500.0                # Maximum stock price
MIN_VOLUME = 300000              # Minimum average volume (lowered from 500k)
MIN_HOLDING_DAYS = 0             # Minimum holding period (disabled for testing)

# Risk Management
RISK_REWARD_RATIO = 2.0          # 2:1 risk/reward
STOP_ATR_MULTIPLE = 1.5          # Stop loss as multiple of ATR

# Trading Parameters
REFRESH_MINUTES = 5              # Scan interval (5 minutes)
THREADS = 8                      # Concurrent threads
MAX_SHARES_PER_ORDER = 200       # Maximum shares per order
MAX_DAILY_ORDERS = 30            # Daily order limit
CASH_PER_TRADE = 2000            # Capital per trade
LIMIT_OFFSET = 0.03              # $0.03 offset for limit orders
LOG_FILE = "bot6_trade_log.csv"  # Trade log file

# IBKR config
IB_HOST = "127.0.0.1"
IB_PORT = 4002                   # Paper trading port
IB_CLIENT_ID = 607               # Unique client ID for Bot 6

# Universe selection
INCLUDE_SP500 = True
INCLUDE_NASDAQ100 = True
INCLUDE_TOP_GAINERS = True
MAX_UNIVERSE_SIZE = 200

# -----------------------
# GLOBALS
# -----------------------
session = requests.Session()
session.headers.update({"User-Agent": "Mozilla/5.0"})
ib = IB()
daily_order_count = 0
active_symbols = set()
position_open_time = {}

# -----------------------
# UTILITIES
# -----------------------
def log_row(row):
    """Log trade events to CSV"""
    header = ['timestamp', 'action', 'symbol', 'qty', 'entry_price', 
              'stop_price', 'target_price', 'note']
    if not os.path.exists(LOG_FILE):
        with open(LOG_FILE, 'w', newline='') as f:
            f.write(",".join(header) + "\n")
    with open(LOG_FILE, 'a', newline='') as f:
        f.write(",".join([str(x) for x in row]) + "\n")

def limit_price_offset(side, reference_price, offset=LIMIT_OFFSET):
    """Calculate limit price with offset"""
    if reference_price is None or reference_price == 0:
        return None
    if side == 'BUY':
        return round(reference_price + offset, 2)
    else:
        return round(max(0.01, reference_price - offset), 2)

def check_min_holding_period(symbol):
    """Check if minimum holding period has passed"""
    if symbol not in position_open_time:
        return True
    if MIN_HOLDING_DAYS == 0:
        return True
    holding_time = (datetime.now() - position_open_time[symbol]).total_seconds()
    min_holding_seconds = MIN_HOLDING_DAYS * 24 * 3600
    return holding_time >= min_holding_seconds

# -----------------------
# MARKET UNIVERSE HELPERS (NO HARDCODED FALLBACKS)
# -----------------------
def get_sp500_tickers():
    """Fetch S&P 500 tickers from Wikipedia - returns empty list if fails"""
    url = "https://en.wikipedia.org/wiki/List_of_S%26P_500_companies"
    try:
        r = session.get(url, timeout=15)
        r.raise_for_status()
        tables = pd.read_html(StringIO(r.text))
        for t in tables:
            if 'Symbol' in t.columns and t.shape[0] > 100:
                tickers = t['Symbol'].tolist()
                tickers = [x.replace('.', '-') for x in tickers]
                print(f"✓ Loaded {len(tickers)} S&P 500 tickers")
                return tickers
    except Exception as e:
        print(f"✗ SP500 fetch error: {e}")
    return []  # Return empty list, no fallback

def get_nasdaq100_tickers():
    """Fetch NASDAQ 100 tickers - returns empty list if fails"""
    url = "https://en.wikipedia.org/wiki/Nasdaq-100"
    try:
        r = session.get(url, timeout=15)
        r.raise_for_status()
        tables = pd.read_html(StringIO(r.text))
        for t in tables:
            if 'Ticker' in t.columns and t.shape[0] > 50:
                tickers = t['Ticker'].tolist()
                tickers = [x.replace('.', '-') for x in tickers]
                print(f"✓ Loaded {len(tickers)} NASDAQ 100 tickers")
                return tickers
    except Exception as e:
        print(f"✗ NASDAQ100 fetch error: {e}")
    return []  # Return empty list, no fallback

def get_yahoo_top_gainers(count=100):
    """Fetch top gainers from Yahoo Finance - returns empty list if fails"""
    url = f"https://finance.yahoo.com/screener/predefined/day_gainers?count={count}&offset=0"
    try:
        r = session.get(url, timeout=15)
        r.raise_for_status()
        text = r.text
        pattern = re.compile(r'\"symbol\"\:\"([A-Z0-9\.\-]+)\"')
        tickers = pattern.findall(text)
        tickers = list(set([t.replace('.', '-') for t in tickers]))
        
        # Clean tickers
        valid_tickers = []
        for ticker in tickers:
            if ticker.startswith('$') or '-' in ticker:
                if '.TO' in ticker:
                    valid_tickers.append(ticker.replace('.TO', '-TO'))
                elif '-TO' in ticker:
                    valid_tickers.append(ticker)
                else:
                    continue
            else:
                valid_tickers.append(ticker)
        
        print(f"✓ Loaded {len(valid_tickers)} top gainers")
        return valid_tickers
    except Exception as e:
        print(f"✗ Yahoo gainers fetch error: {e}")
    return []  # Return empty list, no fallback

def clean_universe(tickers):
    """Remove invalid symbols from universe"""
    if not tickers:
        return []
    
    cleaned = []
    invalid_patterns = [
        r'^\$',           # Starts with $
        r'[^\w\.-]',      # Contains invalid characters
        r'\.{2,}',        # Multiple dots
        r'^\.|\.$',       # Starts or ends with dot
    ]
    
    for ticker in tickers:
        is_valid = True
        for pattern in invalid_patterns:
            if re.search(pattern, ticker):
                is_valid = False
                break
        
        if is_valid and len(ticker) > 0 and len(ticker) < 10:
            cleaned.append(ticker)
    
    return cleaned

def build_universe():
    """Build trading universe from multiple sources - NO HARDCODED FALLBACKS"""
    universe = []
    
    if INCLUDE_SP500:
        sp500 = get_sp500_tickers()
        if sp500:
            universe.extend(sp500)
        else:
            print("⚠️ No S&P 500 data available")
    
    if INCLUDE_NASDAQ100:
        nasdaq = get_nasdaq100_tickers()
        if nasdaq:
            universe.extend(nasdaq)
        else:
            print("⚠️ No NASDAQ 100 data available")
    
    if INCLUDE_TOP_GAINERS:
        gainers = get_yahoo_top_gainers(count=150)
        if gainers:
            universe.extend(gainers)
        else:
            print("⚠️ No top gainers data available")
    
    if not universe:
        print("❌ ERROR: No tickers found from any source!")
        print("   Please check your internet connection and try again.")
        return []
    
    # Deduplicate and clean
    universe = list(dict.fromkeys(universe))
    universe = clean_universe(universe)
    
    # Limit universe size
    if len(universe) > MAX_UNIVERSE_SIZE:
        universe = universe[:MAX_UNIVERSE_SIZE]
    
    print(f"\n✅ Final universe size: {len(universe)}")
    return universe

# -----------------------
# DATA FETCHING
# -----------------------
def fetch_daily(ticker, period="3mo"):
    """Fetch daily data with error handling"""
    try:
        df = yf.Ticker(ticker).history(period=period)
        if df.empty:
            return pd.DataFrame()
        return df
    except Exception as e:
        return pd.DataFrame()

def fetch_intraday(ticker, period="1d", interval="5m"):
    """Fetch intraday data for current day context"""
    try:
        df = yf.Ticker(ticker).history(period=period, interval=interval)
        if df.empty:
            return pd.DataFrame()
        return df
    except Exception as e:
        return pd.DataFrame()

# -----------------------
# INDICATORS
# -----------------------
def add_indicators(df):
    """Add all required indicators to dataframe"""
    # EMAs
    df['EMA8'] = df['Close'].ewm(span=EMA_FAST, adjust=False).mean()
    df['EMA21'] = df['Close'].ewm(span=EMA_MID, adjust=False).mean()
    df['EMA50'] = df['Close'].ewm(span=EMA_SLOW, adjust=False).mean()
    
    # ATR (Average True Range)
    df['TR'] = np.maximum(
        df['High'] - df['Low'],
        np.maximum(
            abs(df['High'] - df['Close'].shift()),
            abs(df['Low'] - df['Close'].shift())
        )
    )
    df['ATR'] = df['TR'].rolling(window=14).mean()
    
    # Volume average
    df['Volume_Avg'] = df['Volume'].rolling(window=20).mean()
    
    # Price changes
    df['Pct_Change'] = df['Close'].pct_change() * 100
    
    return df

# -----------------------
# BOT 6 LOGIC - EMA CROSSBACK CONTINUATION (RELAXED)
# -----------------------
def check_bot6(ticker, df):
    """
    EMA Crossback Continuation Strategy - RELAXED CONDITIONS
    """
    if df.shape[0] < 60:
        return None
    
    df = add_indicators(df)
    
    # Get latest data points
    latest = df.iloc[-1]
    recent = df.tail(6)
    
    # Check for NaN values
    if any(pd.isna([latest['Close'], latest['Volume_Avg'], 
                    latest['EMA8'], latest['EMA21'], latest['EMA50']])):
        return None
    
    # Basic price and volume filters
    if latest['Close'] < MIN_PRICE or latest['Close'] > MAX_PRICE:
        return None
    
    if latest['Volume_Avg'] < MIN_VOLUME:
        return None
    
    # 1. EMA Stack Check (8 > 21 > 50)
    if not (latest['EMA8'] > latest['EMA21'] > latest['EMA50']):
        return None
    
    # 2. Price near or above EMA21 (allow 2% below)
    if latest['Close'] < latest['EMA21'] * 0.98:
        return None
    
    # 3. Recent pullback to EMA21 (touch or within 1% in last 5 days)
    touched_ema21 = False
    for i in range(-5, 0):
        row = df.iloc[i]
        if pd.isna(row['EMA21']):
            continue
        # Check if price touched or crossed EMA21
        if row['Low'] <= row['EMA21'] <= row['High']:
            touched_ema21 = True
            break
        # Check if close is within 1% of EMA21
        if abs(row['Close'] - row['EMA21']) / row['EMA21'] <= 0.01:
            touched_ema21 = True
            break
    
    if not touched_ema21:
        return None
    
    # 4. ATR contraction (allow up to 10% higher)
    recent_atr_avg = recent['ATR'].iloc[:-1].mean()
    if pd.isna(recent_atr_avg):
        return None
    if latest['ATR'] > recent_atr_avg * 1.1:
        return None
    
    # 5. Breakout near recent high (allow within 2%)
    recent_high = recent['High'].iloc[:-1].max()
    if pd.isna(recent_high):
        return None
    if latest['Close'] < recent_high * 0.98:
        return None
    
    # 6. Volume expansion
    vol_ratio = latest['Volume'] / latest['Volume_Avg']
    if vol_ratio < VOLUME_EXPANSION:
        return None
    
    # Calculate stop loss and targets
    stop_price = latest['EMA21'] * 0.98  # 2% below EMA21
    atr_stop = latest['Close'] - (latest['ATR'] * STOP_ATR_MULTIPLE)
    stop_price = max(stop_price, atr_stop)
    
    risk = latest['Close'] - stop_price
    if risk <= 0:
        return None
        
    target_price = latest['Close'] + (risk * RISK_REWARD_RATIO)
    
    return {
        'ticker': ticker,
        'pattern': 'Bot6_EMA_Crossback',
        'entry_price': round(latest['Close'], 2),
        'stop_price': round(stop_price, 2),
        'target_price': round(target_price, 2),
        'risk_amount': round(risk, 2),
        'ema8': round(latest['EMA8'], 2),
        'ema21': round(latest['EMA21'], 2),
        'ema50': round(latest['EMA50'], 2),
        'volume_ratio': round(vol_ratio, 2),
        'atr': round(latest['ATR'], 2),
        'note': f"EMA{EMA_FAST}/{EMA_MID}/{EMA_SLOW} crossback, vol={vol_ratio:.1f}x"
    }

# -----------------------
# IBKR INTEGRATION
# -----------------------
def connect_ib(max_attempts=3):
    """Connect to IBKR with retry logic"""
    delay = 1
    attempts = 0
    
    while attempts < max_attempts:
        attempts += 1
        try:
            if ib.isConnected():
                return True
            
            ib.connect(IB_HOST, IB_PORT, clientId=IB_CLIENT_ID)
            
            if ib.isConnected():
                try:
                    ib.reqMarketDataType(1)  # Live data
                except:
                    pass
                print(f"✅ Connected to IBKR (Client ID: {IB_CLIENT_ID})")
                return True
        except Exception as e:
            print(f"⚠️ IBKR connect attempt {attempts} failed: {e}")
        
        time.sleep(delay)
        delay = min(delay * 2, 30)
    
    return False

def size_for_trade(price):
    """Calculate position size based on cash per trade"""
    if price <= 0:
        return 0
    qty = int(CASH_PER_TRADE // price)
    qty = min(qty, MAX_SHARES_PER_ORDER)
    return max(1, qty)

def place_long_bracket(contract, qty, entry_price, stop_price, target_price, note=""):
    """Place a long bracket order"""
    global daily_order_count, active_symbols, position_open_time
    
    if daily_order_count >= MAX_DAILY_ORDERS:
        print("Daily order cap reached; skipping.")
        return False
    
    if contract.symbol in active_symbols:
        print(f"{contract.symbol} already has active order; skipping.")
        return False
    
    if qty <= 0:
        return False
    
    adjusted_entry = limit_price_offset('BUY', entry_price, LIMIT_OFFSET)
    
    print(f"\n*** PLACING LONG ORDER ***")
    print(f"Symbol: {contract.symbol}")
    print(f"Entry: ${entry_price:.2f} (limit: ${adjusted_entry:.2f}) x {qty} shares")
    print(f"Stop: ${stop_price:.2f}")
    print(f"Target: ${target_price:.2f}")
    
    try:
        parent = LimitOrder('BUY', qty, adjusted_entry)
        trade = ib.placeOrder(contract, parent)
        print(f"Placed BUY limit {contract.symbol} @ ${adjusted_entry:.2f}")
        time.sleep(1.0)
        
        entry_fill = entry_price
        try:
            if hasattr(trade, 'orderStatus') and trade.orderStatus.avgFillPrice:
                entry_fill = trade.orderStatus.avgFillPrice
        except:
            pass
        
        take_profit = LimitOrder('SELL', qty, round(target_price, 2))
        take_profit.parentId = parent.orderId
        take_profit.transmit = False
        
        stop_loss = StopOrder('SELL', qty, round(stop_price, 2))
        stop_loss.parentId = parent.orderId
        stop_loss.transmit = True
        
        ib.placeOrder(contract, take_profit)
        ib.placeOrder(contract, stop_loss)
        
        daily_order_count += 1
        active_symbols.add(contract.symbol)
        position_open_time[contract.symbol] = datetime.now()
        
        log_row([
            datetime.now().isoformat(),
            'BOT6_LONG_OPEN',
            contract.symbol,
            qty,
            entry_fill,
            stop_price,
            target_price,
            note
        ])
        
        print(f"✅ Bracket placed successfully")
        print(f"   TP: ${target_price:.2f} | STOP: ${stop_price:.2f}")
        
        return True
        
    except Exception as e:
        print(f"❌ Error placing order: {e}")
        return False

# -----------------------
# TICKER PROCESSING
# -----------------------
def process_ticker(ticker):
    """Process a single ticker for Bot 6 signals"""
    try:
        if ticker in active_symbols:
            return None
        
        if not check_min_holding_period(ticker):
            return None
        
        daily_df = fetch_daily(ticker, period="3mo")
        if daily_df.empty:
            return None
        
        signal = check_bot6(ticker, daily_df)
        return signal
        
    except Exception as e:
        return None

# -----------------------
# MAIN LOOP
# -----------------------
def main_loop(universe, test_once=False):
    """Main scanning and trading loop"""
    global daily_order_count, active_symbols
    
    print("=" * 60)
    print("BOT 6 - EMA Crossback Continuation Strategy (RELAXED)")
    print("=" * 60)
    print(f"Parameters:")
    print(f"  EMAs: {EMA_FAST}/{EMA_MID}/{EMA_SLOW}")
    print(f"  Volume expansion: {VOLUME_EXPANSION}x")
    print(f"  Min volume: {MIN_VOLUME:,}")
    print(f"  Risk/Reward: 1:{RISK_REWARD_RATIO}")
    print(f"  Cash per trade: ${CASH_PER_TRADE}")
    print(f"  Universe size: {len(universe)}")
    print("=" * 60)
    
    if not universe:
        print("❌ No universe to scan. Exiting.")
        return
    
    if not connect_ib():
        print("⚠️ Failed to connect to IBKR. Running in scan-only mode.")
    
    print("\n🔍 Starting scan...")
    print("=" * 60)
    
    try:
        while True:
            start_time = datetime.now()
            print(f"\n[{start_time.strftime('%Y-%m-%d %H:%M:%S')}] Scanning {len(universe)} symbols...")
            
            if start_time.hour == 9 and start_time.minute < 30:
                daily_order_count = 0
                print("New trading day - reset order counter")
            
            signals_found = 0
            
            with ThreadPoolExecutor(max_workers=THREADS) as executor:
                futures = {executor.submit(process_ticker, ticker): ticker for ticker in universe}
                
                for future in as_completed(futures):
                    ticker = futures[future]
                    try:
                        signal = future.result(timeout=10)
                        if signal:
                            signals_found += 1
                            print(f"\n🔔 SIGNAL: {ticker} @ ${signal['entry_price']}")
                            print(f"    Stop: ${signal['stop_price']} | Target: ${signal['target_price']}")
                            print(f"    Volume: {signal['volume_ratio']}x avg | ATR: ${signal['atr']}")
                            
                            if ib.isConnected():
                                contract = Stock(ticker, 'SMART', 'USD')
                                try:
                                    ib.qualifyContracts(contract)
                                    qty = size_for_trade(signal['entry_price'])
                                    if qty > 0:
                                        place_long_bracket(
                                            contract=contract,
                                            qty=qty,
                                            entry_price=signal['entry_price'],
                                            stop_price=signal['stop_price'],
                                            target_price=signal['target_price'],
                                            note=signal['note']
                                        )
                                except Exception as e:
                                    print(f"  ✗ Order failed: {e}")
                            else:
                                print(f"  ⚠️ Not connected to IBKR - signal found but not traded")
                                
                    except Exception as e:
                        pass
            
            elapsed = (datetime.now() - start_time).total_seconds()
            print(f"\n--- Scan Complete: {signals_found} signals in {elapsed:.1f}s ---")
            print(f"Daily orders: {daily_order_count}/{MAX_DAILY_ORDERS}")
            
            if test_once:
                print("Test mode: exiting after one scan")
                break
            
            time.sleep(REFRESH_MINUTES * 60)
            
    except KeyboardInterrupt:
        print("\n🛑 Stopped by user.")
    finally:
        if ib.isConnected():
            ib.disconnect()
            print("Disconnected from IBKR")

# -----------------------
# ENTRY POINT
# -----------------------
if __name__ == "__main__":
    import argparse
    
    parser = argparse.ArgumentParser(description="BOT 6 - EMA Crossback Continuation Strategy")
    parser.add_argument('--test-now', action='store_true', 
                       help='Run one scan immediately and exit (test mode)')
    parser.add_argument('--ticker', type=str, 
                       help='Single ticker to test (bypasses universe building)')
    parser.add_argument('--universe-size', type=int, default=MAX_UNIVERSE_SIZE,
                       help=f'Maximum universe size (default: {MAX_UNIVERSE_SIZE})')
    
    args = parser.parse_args()
    
    if args.universe_size:
        MAX_UNIVERSE_SIZE = args.universe_size
    
    if args.ticker:
        universe = [args.ticker.upper()]
        print(f"Testing single ticker: {universe[0]}")
    else:
        print("Building trading universe from live sources...")
        universe = build_universe()
        if not universe:
            print("❌ Failed to build universe. Please check your internet connection.")
            print("   Make sure you can access Wikipedia and Yahoo Finance.")
            exit(1)
    
    main_loop(universe, test_once=args.test_now)
