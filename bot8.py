#!/usr/bin/env python3
"""
bot6_ema_crossback_fixed.py - ENHANCED WITH 12K+ TICKERS

BOT 6 - EMA Crossback Continuation Strategy
Trend continuation bot using 8/21/50 EMA structure.
Integrated with IBKR paper trading.
- Long only strategy
- Requires EMA stack (8 > 21 > 50)
- Price above EMAs with pullback to EMA21
- ATR contraction and volume expansion for entry
- NOW WITH 12,000+ TICKER UNIVERSE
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
from datetime import datetime, timedelta
from concurrent.futures import ThreadPoolExecutor, as_completed
from collections import defaultdict
from functools import lru_cache
import hashlib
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
MAX_UNIVERSE_SIZE = 12000        # Now targeting 12,000+ tickers
MAX_RETRIES = 3
TICKER_CACHE_FILE = "ticker_cache_12k.csv"
CACHE_DURATION_HOURS = 24        # Cache for 24 hours

# Rate limiting
RATE_LIMIT_DELAY = 0.5           # Seconds between requests to same domain
BATCH_SIZE = 100                 # Process in batches

# -----------------------
# GLOBALS
# -----------------------
session = requests.Session()
session.headers.update({"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"})
ib = IB()
daily_order_count = 0
active_symbols = set()
position_open_time = {}

# Rate limiter dictionary
last_request_time = defaultdict(float)

# -----------------------
# ENHANCED FETCH WITH RATE LIMITING
# -----------------------
def fetch_with_retries(url, max_retries=MAX_RETRIES, timeout=10):
    """Enhanced fetch with rate limiting and retries"""
    # Extract domain for rate limiting
    from urllib.parse import urlparse
    domain = urlparse(url).netloc or "default"
    
    # Apply rate limiting
    current_time = time.time()
    time_since_last = current_time - last_request_time[domain]
    if time_since_last < RATE_LIMIT_DELAY:
        time.sleep(RATE_LIMIT_DELAY - time_since_last)
    
    for attempt in range(max_retries):
        try:
            last_request_time[domain] = time.time()
            response = session.get(url, timeout=timeout)
            response.raise_for_status()
            
            # Handle rate limiting headers
            if 'retry-after' in response.headers:
                retry_after = int(response.headers['retry-after'])
                if retry_after > 0:
                    print(f"Rate limited, waiting {retry_after}s...")
                    time.sleep(min(retry_after, 10))
                    continue
                    
            return response
        except requests.exceptions.RequestException as e:
            wait_time = min(2 ** attempt, 10)  # Exponential backoff
            print(f"⚠️ Retry {attempt + 1}/{max_retries} failed for {url}: {e}")
            time.sleep(wait_time)
    
    raise Exception(f"❌ Failed after {max_retries} retries: {url}")

# -----------------------
# ENHANCED TICKER FETCHING (12K+ TICKERS)
# -----------------------
def load_index_components_enhanced():
    """Load multiple index components for broader coverage"""
    sources = {
        "S&P 500": "https://en.wikipedia.org/wiki/List_of_S%26P_500_companies",
        "S&P 400": "https://en.wikipedia.org/wiki/List_of_S%26P_400_companies",  # Mid-cap
        "S&P 600": "https://en.wikipedia.org/wiki/List_of_S%26P_600_companies",  # Small-cap
        "Dow Jones": "https://en.wikipedia.org/wiki/Dow_Jones_Industrial_Average",
        "NASDAQ-100": "https://en.wikipedia.org/wiki/NASDAQ-100",
        "Russell 2000": "https://en.wikipedia.org/wiki/Russell_2000_Index"
    }
    
    tickers = {}
    for name, url in sources.items():
        try:
            response = fetch_with_retries(url, timeout=15)
            tables = pd.read_html(StringIO(response.text))
            for table in tables:
                # Find symbol column (various naming conventions)
                sym_col = None
                for col in ['Symbol', 'Ticker', 'Ticker symbol', 'Stock symbol']:
                    if col in table.columns:
                        sym_col = col
                        break
                
                if sym_col:
                    for sym in table[sym_col].dropna().astype(str):
                        clean = sym.replace(".", "-").strip()
                        if clean and len(clean) <= 5:
                            tickers[clean] = f"Index_{name}"
                    print(f"✔️ Loaded {len(table)} from {name}")
                    break
        except Exception as e:
            print(f"⚠️ Failed to load {name}: {e}")
    
    return tickers

def fetch_all_nasdaq_tickers():
    """Fetch ALL NASDAQ listed tickers (not just major ones)"""
    url = "https://www.nasdaqtrader.com/dynamic/SymDir/nasdaqlisted.txt"
    tickers = {}
    
    try:
        res = fetch_with_retries(url)
        df = pd.read_csv(StringIO(res.text), sep='|')
        df = df[df['Test Issue'] == 'N']
        
        # Include all NASDAQ stocks, including small caps
        for _, row in df.iterrows():
            symbol = str(row.get('Symbol', '')).strip()
            if symbol and symbol.lower() != 'nan' and len(symbol) <= 5:
                # Add market cap category if available
                market_cat = row.get('Market Category', 'Unknown')
                tickers[symbol] = f"NASDAQ_{market_cat}"
        
        print(f"✅ Loaded {len(tickers)} NASDAQ tickers")
    except Exception as e:
        print(f"❌ NASDAQ fetch failed: {e}")
    
    return tickers

def fetch_all_nyse_tickers():
    """Fetch ALL NYSE and AMEX listed tickers"""
    url = "https://www.nasdaqtrader.com/dynamic/SymDir/otherlisted.txt"
    tickers = {}
    
    try:
        res = fetch_with_retries(url)
        df = pd.read_csv(StringIO(res.text), sep='|')
        df = df[df['Test Issue'] == 'N']
        
        for _, row in df.iterrows():
            symbol = str(row.get('ACT Symbol', '')).strip()
            if symbol and symbol.lower() != 'nan' and len(symbol) <= 5:
                exchange = 'NYSE' if 'NYSE' in str(row.get('Exchange', '')) else 'AMEX'
                tickers[symbol] = exchange
        
        print(f"✅ Loaded {len(tickers)} NYSE/AMEX tickers")
    except Exception as e:
        print(f"❌ NYSE/AMEX fetch failed: {e}")
    
    return tickers

def fetch_otc_tickers():
    """Fetch OTC markets tickers (OTCQX, OTCQB, PINK)"""
    # Use OTC Markets API (free tier)
    otc_sources = {
        'OTCQX': 'https://www.otcmarkets.com/research/otcqx-companies.csv',
        'OTCQB': 'https://www.otcmarkets.com/research/otcqb-companies.csv',
        'PINK': 'https://www.otcmarkets.com/research/pink-current-companies.csv'
    }
    
    tickers = {}
    
    for tier, url in otc_sources.items():
        try:
            res = fetch_with_retries(url, timeout=15)
            # Parse CSV content
            lines = res.text.strip().split('\n')
            for line in lines[1:]:  # Skip header
                parts = line.split(',')
                if len(parts) > 0:
                    symbol = parts[0].strip().replace('.', '-')
                    if symbol and len(symbol) <= 5:
                        tickers[symbol] = f"OTC_{tier}"
            
            tier_count = sum(1 for v in tickers.values() if v == f"OTC_{tier}")
            print(f"✅ Loaded {tier_count} {tier} tickers")
            time.sleep(1)  # Be respectful between requests
        except Exception as e:
            print(f"⚠️ Failed to load {tier} tickers: {e}")
    
    return tickers

def fetch_etf_tickers():
    """Fetch ETF tickers from NASDAQ"""
    tickers = {}
    
    try:
        # NASDAQ ETF list endpoint
        url = "https://www.nasdaq.com/market-activity/etfs"
        res = fetch_with_retries(url, timeout=15)
        
        # Parse ETF symbols from page
        # Look for pattern of ETF symbols (typically 3-4 letters)
        etf_pattern = r'<a href="/market-activity/etfs/([A-Z]{3,4})"'
        matches = re.findall(etf_pattern, res.text)
        
        for symbol in set(matches):
            if symbol and len(symbol) <= 4:
                tickers[symbol] = "ETF"
        
        print(f"✅ Loaded {len(tickers)} ETF tickers")
    except Exception as e:
        print(f"⚠️ Failed to load ETF list: {e}")
    
    return tickers

def fetch_top_volume_tickers():
    """Fetch high volume tickers to ensure liquid stocks are included"""
    url = "https://finance.yahoo.com/screener/predefined/most_actives"
    tickers = {}
    
    try:
        res = fetch_with_retries(url, timeout=15)
        # Extract symbols using regex
        symbol_pattern = r'\"symbol\"\:\"([A-Z]{1,5})\"'
        matches = re.findall(symbol_pattern, res.text)
        
        for symbol in set(matches):
            if symbol and len(symbol) <= 5:
                tickers[symbol] = "High_Volume"
        
        print(f"✅ Loaded {len(tickers)} high volume tickers")
    except Exception as e:
        print(f"⚠️ Failed to load high volume tickers: {e}")
    
    return tickers

def fetch_all_us_tickers(force_refresh=False):
    """Fetch 12,000+ US tickers with caching and rate limiting"""
    
    # Check cache
    if not force_refresh and os.path.exists(TICKER_CACHE_FILE):
        try:
            cache_age = time.time() - os.path.getmtime(TICKER_CACHE_FILE)
            if cache_age < (CACHE_DURATION_HOURS * 3600):
                print(f"🗂️ Loading cached tickers from {TICKER_CACHE_FILE}")
                df_cache = pd.read_csv(TICKER_CACHE_FILE)
                if 'Symbol' in df_cache.columns and 'Sector' in df_cache.columns:
                    tickers = dict(zip(df_cache['Symbol'], df_cache['Sector']))
                    print(f"✅ Loaded {len(tickers)} tickers from cache")
                    if len(tickers) >= 12000:
                        return tickers
                    else:
                        print(f"⚠️ Cache only has {len(tickers)} tickers, refreshing...")
        except Exception as e:
            print(f"⚠️ Cache read error: {e}")
    
    print("🔄 Fetching fresh tickers (this will take 2-3 minutes)...")
    print("=" * 60)
    
    tickers = {}
    
    # Fetch from all sources
    sources = [
        ("NASDAQ", fetch_all_nasdaq_tickers),
        ("NYSE/AMEX", fetch_all_nyse_tickers),
        ("Indices", load_index_components_enhanced),
        ("OTC Markets", fetch_otc_tickers),
        ("ETFs", fetch_etf_tickers),
        ("High Volume", fetch_top_volume_tickers)
    ]
    
    for source_name, source_func in sources:
        print(f"\n📊 Fetching {source_name} tickers...")
        try:
            source_tickers = source_func()
            before_count = len(tickers)
            tickers.update(source_tickers)
            added = len(tickers) - before_count
            print(f"   Added {added} new tickers from {source_name}")
        except Exception as e:
            print(f"   ❌ Error fetching {source_name}: {e}")
        
        # Delay between major sources
        time.sleep(2)
    
    # Filter invalid tickers
    valid_tickers = {}
    invalid_count = 0
    
    for symbol, sector in tickers.items():
        # Basic validation
        if not symbol or len(symbol) > 6:
            invalid_count += 1
            continue
        
        # Remove obvious garbage
        if any(x in symbol for x in ['$', '^', '*', '?', '@']):
            invalid_count += 1
            continue
        
        # Must be primarily letters
        if not re.match(r'^[A-Z][A-Z0-9\.\-]{0,5}$', symbol):
            invalid_count += 1
            continue
        
        valid_tickers[symbol] = sector
    
    print(f"\n{'='*60}")
    print(f"✅ TOTAL TICKERS FETCHED: {len(valid_tickers)}")
    print(f"   Filtered out: {invalid_count} invalid tickers")
    print(f"{'='*60}")
    
    # Show breakdown by source
    source_counts = defaultdict(int)
    for sector in valid_tickers.values():
        source_type = sector.split('_')[0] if '_' in sector else sector[:10]
        source_counts[source_type] += 1
    
    print("\n📊 Source breakdown:")
    for source, count in sorted(source_counts.items(), key=lambda x: x[1], reverse=True):
        print(f"   {source}: {count}")
    
    # Save to cache
    df_cache = pd.DataFrame(list(valid_tickers.items()), columns=["Symbol", "Sector"])
    df_cache.to_csv(TICKER_CACHE_FILE, index=False)
    print(f"\n💾 Cached {len(valid_tickers)} tickers to {TICKER_CACHE_FILE}")
    
    return valid_tickers

def build_universe():
    """Build trading universe with 12,000+ tickers"""
    print("Building enhanced trading universe from live sources...")
    print("Target: 12,000+ US tickers")
    
    # Fetch all US tickers
    all_tickers = fetch_all_us_tickers()
    
    if not all_tickers:
        print("❌ ERROR: No tickers found from any source!")
        print("   Please check your internet connection and try again.")
        return []
    
    # Convert to list
    universe = list(all_tickers.keys())
    
    # Shuffle for better distribution (optional)
    import random
    random.seed(42)
    random.shuffle(universe)
    
    # Limit universe size if needed
    if len(universe) > MAX_UNIVERSE_SIZE:
        universe = universe[:MAX_UNIVERSE_SIZE]
        print(f"⚠️ Limited to {MAX_UNIVERSE_SIZE} tickers (from {len(all_tickers)} total)")
    
    print(f"\n✅ Final universe size: {len(universe)} tickers ready for scanning")
    print(f"📝 Sample tickers: {', '.join(universe[:20])}")
    
    return universe

# -----------------------
# DATA FETCHING (Optimized)
# -----------------------
@lru_cache(maxsize=128)
def get_ticker_info(ticker):
    """Cache ticker info to reduce repeated calls"""
    try:
        return yf.Ticker(ticker)
    except:
        return None

def fetch_daily(ticker, period="3mo"):
    """Fetch daily data with error handling and caching"""
    try:
        ticker_obj = get_ticker_info(ticker)
        if ticker_obj is None:
            return pd.DataFrame()
        
        df = ticker_obj.history(period=period)
        if df.empty or len(df) < 50:
            return pd.DataFrame()
        return df
    except Exception as e:
        return pd.DataFrame()

def fetch_intraday(ticker, period="1d", interval="5m"):
    """Fetch intraday data for current day context"""
    try:
        ticker_obj = get_ticker_info(ticker)
        if ticker_obj is None:
            return pd.DataFrame()
        
        df = ticker_obj.history(period=period, interval=interval)
        if df.empty:
            return pd.DataFrame()
        return df
    except Exception as e:
        return pd.DataFrame()

# -----------------------
# INDICATORS (unchanged from original)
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
# BOT 6 LOGIC (unchanged from original)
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
# UTILITIES (unchanged from original)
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
# IBKR INTEGRATION (unchanged from original)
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
# TICKER PROCESSING (unchanged from original)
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
# MAIN LOOP (unchanged from original)
# -----------------------
def main_loop(universe, test_once=False):
    """Main scanning and trading loop"""
    global daily_order_count, active_symbols
    
    print("=" * 60)
    print("BOT 6 - EMA Crossback Continuation Strategy (ENHANCED UNIVERSE)")
    print("=" * 60)
    print(f"Parameters:")
    print(f"  EMAs: {EMA_FAST}/{EMA_MID}/{EMA_SLOW}")
    print(f"  Volume expansion: {VOLUME_EXPANSION}x")
    print(f"  Min volume: {MIN_VOLUME:,}")
    print(f"  Risk/Reward: 1:{RISK_REWARD_RATIO}")
    print(f"  Cash per trade: ${CASH_PER_TRADE}")
    print(f"  Universe size: {len(universe):,} tickers")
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
            print(f"\n[{start_time.strftime('%Y-%m-%d %H:%M:%S')}] Scanning {len(universe):,} symbols...")
            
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
    parser.add_argument('--force-refresh', action='store_true',
                       help='Force refresh of ticker cache')
    
    args = parser.parse_args()
    
    if args.universe_size:
        MAX_UNIVERSE_SIZE = args.universe_size
    
    if args.force_refresh:
        # Clear cache and force refresh
        if os.path.exists(TICKER_CACHE_FILE):
            os.remove(TICKER_CACHE_FILE)
            print("🗑️ Cache cleared, will fetch fresh tickers")
    
    if args.ticker:
        universe = [args.ticker.upper()]
        print(f"Testing single ticker: {universe[0]}")
    else:
        print("Building enhanced trading universe from live sources...")
        print("This will fetch 12,000+ US tickers (may take 2-3 minutes first time)")
        universe = build_universe()
        if not universe:
            print("❌ Failed to build universe. Please check your internet connection.")
            print("   Make sure you can access Wikipedia, NASDAQ, and OTC Markets.")
            exit(1)
    
    main_loop(universe, test_once=args.test_now)
