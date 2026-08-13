#!/usr/bin/env python3
"""
bot6_ema_crossback_fixed.py - ENHANCED WITH 12K+ TICKERS & QUALITY FOCUS

BOT 6 - EMA Crossback Continuation Strategy
Trend continuation bot using 8/21/50 EMA structure.
Integrated with IBKR paper trading.
- Long only strategy
- Requires EMA stack (8 > 21 > 50)
- Price above EMAs with pullback to EMA21
- ATR contraction and volume expansion for entry
- NOW WITH 12,000+ TICKER UNIVERSE & QUALITY SCORING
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
# QUALITY-FOCUSED CONFIG
# -----------------------
# EMA Parameters
EMA_FAST = 8
EMA_MID = 21
EMA_SLOW = 50

# Entry Conditions (STRICTER for quality)
VOLUME_EXPANSION = 1.5           # Higher volume confirmation (was 1.2)
MIN_PRICE = 5.0                  # Avoid penny stocks (was 2.0)
MAX_PRICE = 300.0                # Avoid overextended (was 500)
MIN_VOLUME = 500000              # Require liquid stocks (was 300k)
ATR_CONTRACTION_PERIOD = 5       
MIN_HOLDING_DAYS = 0             

# Quality Scoring (NEW)
MIN_QUALITY_SCORE = 70           # Minimum quality score to trade (0-100)
SHOW_ALL_SIGNALS = True          # Show low-quality signals in log but don't trade

# Risk Management (wider stops for quality setups)
RISK_REWARD_RATIO = 2.5          # Better risk/reward (was 2.0)
STOP_ATR_MULTIPLE = 2.0          # Wider stop for quality (was 1.5)

# Trading Parameters - QUALITY FOCUSED
REFRESH_MINUTES = 15             # Scan every 15 min (was 5)
THREADS = 8                      # Concurrent threads
MAX_SHARES_PER_ORDER = 1000      # Size up on quality (was 200)
MAX_DAILY_ORDERS = 5             # Max 5 trades per day (was 30)
CASH_PER_TRADE = 10000           # More capital per trade (was 2000)
LIMIT_OFFSET = 0.05              # Slippage buffer (was 0.03)
LOG_FILE = "bot6_trade_log.csv"  
QUALITY_LOG_FILE = "bot6_quality_log.csv"  # New: log all signals with quality

# IBKR config
IB_HOST = "127.0.0.1"
IB_PORT = 4002                   # Paper trading port
IB_CLIENT_ID = 609               # Unique client ID for Bot 6

# Universe selection
MAX_UNIVERSE_SIZE = 5000         # Quality over quantity (was 12000)
MAX_RETRIES = 3
TICKER_CACHE_FILE = "ticker_cache_12k.csv"
CACHE_DURATION_HOURS = 24        

# Rate limiting
RATE_LIMIT_DELAY = 0.5           
BATCH_SIZE = 100                 

# -----------------------
# GLOBALS
# -----------------------
session = requests.Session()
session.headers.update({"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"})
ib = IB()
daily_order_count = 0
active_symbols = set()
position_open_time = {}
daily_signals = []  # Track signals for the day

# Rate limiter dictionary
last_request_time = defaultdict(float)

# -----------------------
# ENHANCED FETCH WITH RATE LIMITING
# -----------------------
def fetch_with_retries(url, max_retries=MAX_RETRIES, timeout=10):
    """Enhanced fetch with rate limiting and retries"""
    from urllib.parse import urlparse
    domain = urlparse(url).netloc or "default"
    
    current_time = time.time()
    time_since_last = current_time - last_request_time[domain]
    if time_since_last < RATE_LIMIT_DELAY:
        time.sleep(RATE_LIMIT_DELAY - time_since_last)
    
    for attempt in range(max_retries):
        try:
            last_request_time[domain] = time.time()
            response = session.get(url, timeout=timeout)
            response.raise_for_status()
            
            if 'retry-after' in response.headers:
                retry_after = int(response.headers['retry-after'])
                if retry_after > 0:
                    print(f"Rate limited, waiting {retry_after}s...")
                    time.sleep(min(retry_after, 10))
                    continue
                    
            return response
        except requests.exceptions.RequestException as e:
            wait_time = min(2 ** attempt, 10)
            print(f"⚠️ Retry {attempt + 1}/{max_retries} failed for {url}: {e}")
            time.sleep(wait_time)
    
    raise Exception(f"❌ Failed after {max_retries} retries: {url}")

# -----------------------
# QUALITY SCORING SYSTEM (NEW)
# -----------------------
def calculate_quality_score(signal, df):
    """
    Score setup quality from 0-100
    Higher score = better quality setup
    """
    score = 0
    latest = df.iloc[-1]
    
    # 1. Volume Quality (30 points max)
    vol_ratio = signal['volume_ratio']
    if vol_ratio >= 2.5:
        score += 30  # Exceptional volume surge
    elif vol_ratio >= 2.0:
        score += 25  # Strong volume
    elif vol_ratio >= 1.8:
        score += 20  # Good volume
    elif vol_ratio >= 1.5:
        score += 15  # Acceptable volume
    elif vol_ratio >= 1.2:
        score += 8   # Weak volume
    else:
        score += 0   # No volume confirmation
    
    # 2. EMA Alignment Strength (20 points)
    ema_spread_pct = (latest['EMA8'] - latest['EMA50']) / latest['EMA50'] * 100
    if ema_spread_pct > 8:  # Very strong trend
        score += 20
    elif ema_spread_pct > 5:  # Strong trend
        score += 15
    elif ema_spread_pct > 3:  # Moderate trend
        score += 10
    elif ema_spread_pct > 1:  # Weak trend
        score += 5
    else:
        score += 0
    
    # 3. ATR Volatility Sweet Spot (20 points)
    atr_pct = latest['ATR'] / latest['Close'] * 100
    if 2.5 <= atr_pct <= 4.5:  # Sweet spot for continuation
        score += 20
    elif 2.0 <= atr_pct <= 5.0:  # Acceptable range
        score += 15
    elif 1.5 <= atr_pct <= 6.0:  # Wide range
        score += 8
    else:  # Too low or too high volatility
        score += 0
    
    # 4. Price Position Relative to EMAs (15 points)
    price_to_ema21 = latest['Close'] / latest['EMA21']
    price_to_ema8 = latest['Close'] / latest['EMA8']
    
    # Just above EMA21 is ideal (pullback complete)
    if 1.01 <= price_to_ema21 <= 1.03:
        score += 10
    elif 1.00 <= price_to_ema21 <= 1.05:
        score += 5
    
    # Not too extended from EMA8
    if price_to_ema8 <= 1.02:
        score += 5
    elif price_to_ema8 <= 1.04:
        score += 2
    
    # 5. Recent Price Action Quality (15 points)
    # Check for clean pullback pattern
    recent_5d_returns = df['Close'].pct_change().tail(6).head(5).mean() * 100
    recent_3d_returns = df['Close'].pct_change().tail(4).head(3).mean() * 100
    
    # Steady, controlled pullback
    if -1 <= recent_5d_returns <= 1:  # Consolidation
        score += 10
    elif -2 <= recent_5d_returns <= 2:
        score += 5
    
    # Positive momentum in last 3 days
    if recent_3d_returns > 0.5:
        score += 5
    elif recent_3d_returns > 0:
        score += 2
    
    # 6. ATR Contraction Quality (bonus points)
    recent_atr = df['ATR'].tail(6).head(5).mean()
    if latest['ATR'] < recent_atr * 0.9:  # Significant contraction
        score += 10
    elif latest['ATR'] < recent_atr * 0.95:  # Mild contraction
        score += 5
    
    return min(score, 100)  # Cap at 100

def log_quality_signal(ticker, signal, quality_score, was_traded=False):
    """Log all signals with quality scores for analysis"""
    header = ['timestamp', 'symbol', 'entry_price', 'quality_score', 
              'volume_ratio', 'ema_spread', 'atr_pct', 'was_traded', 'note']
    
    if not os.path.exists(QUALITY_LOG_FILE):
        with open(QUALITY_LOG_FILE, 'w', newline='') as f:
            f.write(",".join(header) + "\n")
    
    # Calculate additional metrics
    ema_spread = ((signal['ema8'] - signal['ema50']) / signal['ema50'] * 100) if signal else 0
    atr_pct = (signal['atr'] / signal['entry_price'] * 100) if signal else 0
    
    with open(QUALITY_LOG_FILE, 'a', newline='') as f:
        row = [
            datetime.now().isoformat(),
            ticker,
            signal['entry_price'] if signal else 0,
            quality_score,
            signal['volume_ratio'] if signal else 0,
            round(ema_spread, 2),
            round(atr_pct, 2),
            was_traded,
            signal['note'] if signal else ''
        ]
        f.write(",".join([str(x) for x in row]) + "\n")

# -----------------------
# ENHANCED TICKER FETCHING (12K+ TICKERS)
# -----------------------
def load_index_components_enhanced():
    """Load multiple index components for broader coverage"""
    sources = {
        "S&P 500": "https://en.wikipedia.org/wiki/List_of_S%26P_500_companies",
        "S&P 400": "https://en.wikipedia.org/wiki/List_of_S%26P_400_companies",
        "S&P 600": "https://en.wikipedia.org/wiki/List_of_S%26P_600_companies",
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
    """Fetch ALL NASDAQ listed tickers"""
    url = "https://www.nasdaqtrader.com/dynamic/SymDir/nasdaqlisted.txt"
    tickers = {}
    
    try:
        res = fetch_with_retries(url)
        df = pd.read_csv(StringIO(res.text), sep='|')
        df = df[df['Test Issue'] == 'N']
        
        for _, row in df.iterrows():
            symbol = str(row.get('Symbol', '')).strip()
            if symbol and symbol.lower() != 'nan' and len(symbol) <= 5:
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
    """Fetch OTC markets tickers"""
    otc_sources = {
        'OTCQX': 'https://www.otcmarkets.com/research/otcqx-companies.csv',
        'OTCQB': 'https://www.otcmarkets.com/research/otcqb-companies.csv',
        'PINK': 'https://www.otcmarkets.com/research/pink-current-companies.csv'
    }
    
    tickers = {}
    
    for tier, url in otc_sources.items():
        try:
            res = fetch_with_retries(url, timeout=15)
            lines = res.text.strip().split('\n')
            for line in lines[1:]:
                parts = line.split(',')
                if len(parts) > 0:
                    symbol = parts[0].strip().replace('.', '-')
                    if symbol and len(symbol) <= 5:
                        tickers[symbol] = f"OTC_{tier}"
            
            tier_count = sum(1 for v in tickers.values() if v == f"OTC_{tier}")
            print(f"✅ Loaded {tier_count} {tier} tickers")
            time.sleep(1)
        except Exception as e:
            print(f"⚠️ Failed to load {tier} tickers: {e}")
    
    return tickers

def fetch_etf_tickers():
    """Fetch ETF tickers"""
    tickers = {}
    
    try:
        url = "https://www.nasdaq.com/market-activity/etfs"
        res = fetch_with_retries(url, timeout=15)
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
    """Fetch high volume tickers"""
    url = "https://finance.yahoo.com/screener/predefined/most_actives"
    tickers = {}
    
    try:
        res = fetch_with_retries(url, timeout=15)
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
    """Fetch 12,000+ US tickers with caching"""
    
    if not force_refresh and os.path.exists(TICKER_CACHE_FILE):
        try:
            cache_age = time.time() - os.path.getmtime(TICKER_CACHE_FILE)
            if cache_age < (CACHE_DURATION_HOURS * 3600):
                print(f"🗂️ Loading cached tickers from {TICKER_CACHE_FILE}")
                df_cache = pd.read_csv(TICKER_CACHE_FILE)
                if 'Symbol' in df_cache.columns and 'Sector' in df_cache.columns:
                    tickers = dict(zip(df_cache['Symbol'], df_cache['Sector']))
                    print(f"✅ Loaded {len(tickers)} tickers from cache")
                    return tickers
        except Exception as e:
            print(f"⚠️ Cache read error: {e}")
    
    print("🔄 Fetching fresh tickers (this will take 2-3 minutes)...")
    print("=" * 60)
    
    tickers = {}
    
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
        
        time.sleep(2)
    
    # Filter invalid tickers
    valid_tickers = {}
    invalid_count = 0
    
    for symbol, sector in tickers.items():
        if not symbol or len(symbol) > 6:
            invalid_count += 1
            continue
        
        if any(x in symbol for x in ['$', '^', '*', '?', '@']):
            invalid_count += 1
            continue
        
        if not re.match(r'^[A-Z][A-Z0-9\.\-]{0,5}$', symbol):
            invalid_count += 1
            continue
        
        valid_tickers[symbol] = sector
    
    print(f"\n{'='*60}")
    print(f"✅ TOTAL TICKERS FETCHED: {len(valid_tickers)}")
    print(f"   Filtered out: {invalid_count} invalid tickers")
    print(f"{'='*60}")
    
    # Save to cache
    df_cache = pd.DataFrame(list(valid_tickers.items()), columns=["Symbol", "Sector"])
    df_cache.to_csv(TICKER_CACHE_FILE, index=False)
    print(f"\n💾 Cached {len(valid_tickers)} tickers to {TICKER_CACHE_FILE}")
    
    return valid_tickers

def build_universe():
    """Build trading universe with quality focus"""
    print("Building enhanced trading universe from live sources...")
    print(f"Target: {MAX_UNIVERSE_SIZE:,} quality US tickers")
    
    all_tickers = fetch_all_us_tickers()
    
    if not all_tickers:
        print("❌ ERROR: No tickers found from any source!")
        return []
    
    # Convert to list and filter for quality
    universe = list(all_tickers.keys())
    
    # Prioritize liquid, high-quality tickers
    priority_patterns = ['NASDAQ_Q', 'NYSE', 'High_Volume']
    priority_tickers = []
    regular_tickers = []
    
    for ticker in universe:
        sector = all_tickers.get(ticker, '')
        if any(pattern in sector for pattern in priority_patterns):
            priority_tickers.append(ticker)
        else:
            regular_tickers.append(ticker)
    
    # Build universe: priority first, then regular up to limit
    final_universe = priority_tickers + regular_tickers
    
    if len(final_universe) > MAX_UNIVERSE_SIZE:
        final_universe = final_universe[:MAX_UNIVERSE_SIZE]
        print(f"⚠️ Limited to {MAX_UNIVERSE_SIZE} tickers (quality prioritized)")
    
    print(f"\n✅ Final universe size: {len(final_universe):,} tickers ready for scanning")
    print(f"📝 Quality-focused: {len(priority_tickers):,} liquid tickers prioritized")
    print(f"📝 Sample: {', '.join(final_universe[:20])}")
    
    return final_universe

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
    """Fetch daily data with error handling"""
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
    """Fetch intraday data"""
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
# INDICATORS
# -----------------------
def add_indicators(df):
    """Add all required indicators to dataframe"""
    df['EMA8'] = df['Close'].ewm(span=EMA_FAST, adjust=False).mean()
    df['EMA21'] = df['Close'].ewm(span=EMA_MID, adjust=False).mean()
    df['EMA50'] = df['Close'].ewm(span=EMA_SLOW, adjust=False).mean()
    
    df['TR'] = np.maximum(
        df['High'] - df['Low'],
        np.maximum(
            abs(df['High'] - df['Close'].shift()),
            abs(df['Low'] - df['Close'].shift())
        )
    )
    df['ATR'] = df['TR'].rolling(window=14).mean()
    df['Volume_Avg'] = df['Volume'].rolling(window=20).mean()
    
    # FIXED: Explicitly set fill_method=None to avoid FutureWarning
    df['Pct_Change'] = df['Close'].pct_change(fill_method=None) * 100
    
    return df

# -----------------------
# BOT 6 LOGIC WITH QUALITY SCORING
# -----------------------
def check_bot6(ticker, df):
    """
    EMA Crossback Continuation Strategy - QUALITY FOCUSED
    """
    if df.shape[0] < 60:
        return None
    
    df = add_indicators(df)
    
    latest = df.iloc[-1]
    recent = df.tail(6)
    
    # Check for NaN values
    if any(pd.isna([latest['Close'], latest['Volume_Avg'], 
                    latest['EMA8'], latest['EMA21'], latest['EMA50']])):
        return None
    
    # Stricter price and volume filters
    if latest['Close'] < MIN_PRICE or latest['Close'] > MAX_PRICE:
        return None
    
    if latest['Volume_Avg'] < MIN_VOLUME:
        return None
    
    # 1. EMA Stack Check (8 > 21 > 50)
    if not (latest['EMA8'] > latest['EMA21'] > latest['EMA50']):
        return None
    
    # 2. Price near or above EMA21 (stricter: no below)
    if latest['Close'] < latest['EMA21']:
        return None
    
    # 3. Recent pullback to EMA21 (touch or within 0.5% in last 5 days)
    touched_ema21 = False
    for i in range(-5, 0):
        row = df.iloc[i]
        if pd.isna(row['EMA21']):
            continue
        if row['Low'] <= row['EMA21'] <= row['High']:
            touched_ema21 = True
            break
        if abs(row['Close'] - row['EMA21']) / row['EMA21'] <= 0.005:
            touched_ema21 = True
            break
    
    if not touched_ema21:
        return None
    
    # 4. ATR contraction (stricter)
    recent_atr_avg = recent['ATR'].iloc[:-1].mean()
    if pd.isna(recent_atr_avg):
        return None
    if latest['ATR'] > recent_atr_avg:  # Must be contraction, not expansion
        return None
    
    # 5. Breakout near recent high (stricter)
    recent_high = recent['High'].iloc[:-1].max()
    if pd.isna(recent_high):
        return None
    if latest['Close'] < recent_high * 0.99:  # Within 1% of high
        return None
    
    # 6. Volume expansion (stricter)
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
    
    signal = {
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
    
    # Calculate quality score
    quality_score = calculate_quality_score(signal, df)
    signal['quality_score'] = quality_score
    
    return signal

# -----------------------
# UTILITIES
# -----------------------
def log_row(row):
    """Log trade events to CSV"""
    header = ['timestamp', 'action', 'symbol', 'qty', 'entry_price', 
              'stop_price', 'target_price', 'quality_score', 'note']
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

def get_daily_limit_by_market():
    """Adjust daily limit based on market conditions"""
    try:
        vix = yf.Ticker("^VIX").history(period="5d")['Close'].iloc[-1]
        if vix > 25:  # High volatility
            return 3   # Very selective
        elif vix > 18:  # Normal volatility
            return 5   # Standard quality
        else:  # Low volatility
            return 8   # Can take more
    except:
        return MAX_DAILY_ORDERS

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
                    ib.reqMarketDataType(1)
                except:
                    pass
                print(f"✅ Connected to IBKR (Client ID: {IB_CLIENT_ID})")
                return True
        except Exception as e:
            print(f"⚠️ IBKR connect attempt {attempts} failed: {e}")
        
        time.sleep(delay)
        delay = min(delay * 2, 30)
    
    return False

def size_for_trade(price, quality_score):
    """Size position based on quality score"""
    if price <= 0:
        return 0
    
    # Base position size
    base_qty = int(CASH_PER_TRADE // price)
    
    # Quality multiplier (higher quality = larger position)
    if quality_score >= 90:
        multiplier = 1.5  # 50% larger for elite setups
    elif quality_score >= 80:
        multiplier = 1.25  # 25% larger for great setups
    elif quality_score >= 70:
        multiplier = 1.0   # Standard size
    else:
        multiplier = 0.5   # Half size for lower quality (shouldn't happen with min score)
    
    qty = int(base_qty * multiplier)
    qty = min(qty, MAX_SHARES_PER_ORDER)
    return max(1, qty)

def place_long_bracket(contract, qty, entry_price, stop_price, target_price, quality_score, note=""):
    """Place a long bracket order with quality tracking"""
    global daily_order_count, active_symbols, position_open_time
    
    if daily_order_count >= MAX_DAILY_ORDERS:
        print(f"Daily order cap ({MAX_DAILY_ORDERS}) reached; skipping.")
        return False
    
    if contract.symbol in active_symbols:
        print(f"{contract.symbol} already has active order; skipping.")
        return False
    
    if qty <= 0:
        return False
    
    adjusted_entry = limit_price_offset('BUY', entry_price, LIMIT_OFFSET)
    
    print(f"\n*** PLACING LONG ORDER (Quality: {quality_score}%) ***")
    print(f"Symbol: {contract.symbol}")
    print(f"Entry: ${entry_price:.2f} (limit: ${adjusted_entry:.2f}) x {qty} shares")
    print(f"Stop: ${stop_price:.2f}")
    print(f"Target: ${target_price:.2f}")
    print(f"Quality Score: {quality_score}%")
    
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
            quality_score,
            note
        ])
        
        print(f"✅ Bracket placed successfully")
        print(f"   TP: ${target_price:.2f} | STOP: ${stop_price:.2f}")
        print(f"   Daily orders used: {daily_order_count}/{MAX_DAILY_ORDERS}")
        
        return True
        
    except Exception as e:
        print(f"❌ Error placing order: {e}")
        return False

# -----------------------
# TICKER PROCESSING WITH QUALITY
# -----------------------
def process_ticker(ticker):
    """Process a single ticker for Bot 6 signals with quality scoring"""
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
# MAIN LOOP WITH QUALITY FOCUS
# -----------------------
def main_loop(universe, test_once=False):
    """Main scanning and trading loop with quality filtering"""
    global daily_order_count, active_symbols
    
    print("=" * 60)
    print("BOT 6 - EMA Crossback Continuation Strategy (QUALITY FOCUSED)")
    print("=" * 60)
    print(f"Parameters:")
    print(f"  EMAs: {EMA_FAST}/{EMA_MID}/{EMA_SLOW}")
    print(f"  Volume expansion: {VOLUME_EXPANSION}x")
    print(f"  Min volume: {MIN_VOLUME:,}")
    print(f"  Min price: ${MIN_PRICE} | Max price: ${MAX_PRICE}")
    print(f"  Risk/Reward: 1:{RISK_REWARD_RATIO}")
    print(f"  Min quality score: {MIN_QUALITY_SCORE}%")
    print(f"  Max daily orders: {MAX_DAILY_ORDERS}")
    print(f"  Cash per trade: ${CASH_PER_TRADE}")
    print(f"  Universe size: {len(universe):,} tickers")
    print("=" * 60)
    
    if not universe:
        print("❌ No universe to scan. Exiting.")
        return
    
    # Adjust daily limit based on market conditions
    adaptive_limit = get_daily_limit_by_market()
    if adaptive_limit != MAX_DAILY_ORDERS:
        print(f"📊 Market-adjusted daily limit: {adaptive_limit} (VIX-based)")
    
    if not connect_ib():
        print("⚠️ Failed to connect to IBKR. Running in scan-only mode.")
    
    print("\n🔍 Starting quality-focused scan...")
    print("=" * 60)
    
    try:
        while True:
            start_time = datetime.now()
            print(f"\n[{start_time.strftime('%Y-%m-%d %H:%M:%S')}] Scanning {len(universe):,} symbols...")
            
            if start_time.hour == 9 and start_time.minute < 30:
                daily_order_count = 0
                print("New trading day - reset order counter")
            
            signals_found = 0
            high_quality_signals = 0
            
            with ThreadPoolExecutor(max_workers=THREADS) as executor:
                futures = {executor.submit(process_ticker, ticker): ticker for ticker in universe}
                
                for future in as_completed(futures):
                    ticker = futures[future]
                    try:
                        signal = future.result(timeout=10)
                        if signal:
                            signals_found += 1
                            quality = signal.get('quality_score', 0)
                            
                            # Always log for analysis
                            log_quality_signal(ticker, signal, quality, 
                                             was_traded=(quality >= MIN_QUALITY_SCORE))
                            
                            # Only trade high quality signals
                            if quality >= MIN_QUALITY_SCORE:
                                high_quality_signals += 1
                                print(f"\n🔔 HIGH QUALITY SIGNAL: {ticker} (Score: {quality}%)")
                                print(f"    Entry: ${signal['entry_price']} | Stop: ${signal['stop_price']} | Target: ${signal['target_price']}")
                                print(f"    Volume: {signal['volume_ratio']}x avg | ATR: ${signal['atr']}")
                                print(f"    Quality breakdown: Volume={min(30, signal['volume_ratio']*12):.0f} | Trend=Check | Volatility=Check")
                                
                                if ib.isConnected():
                                    contract = Stock(ticker, 'SMART', 'USD')
                                    try:
                                        ib.qualifyContracts(contract)
                                        qty = size_for_trade(signal['entry_price'], quality)
                                        if qty > 0:
                                            place_long_bracket(
                                                contract=contract,
                                                qty=qty,
                                                entry_price=signal['entry_price'],
                                                stop_price=signal['stop_price'],
                                                target_price=signal['target_price'],
                                                quality_score=quality,
                                                note=f"Quality:{quality}% {signal['note']}"
                                            )
                                    except Exception as e:
                                        print(f"  ✗ Order failed: {e}")
                                else:
                                    print(f"  ⚠️ Not connected to IBKR - signal found but not traded")
                            elif SHOW_ALL_SIGNALS:
                                print(f"\n📊 LOW QUALITY SIGNAL: {ticker} (Score: {quality}% < {MIN_QUALITY_SCORE}%) - Not trading")
                                print(f"    Entry: ${signal['entry_price']} | Volume: {signal['volume_ratio']}x")
                                
                    except Exception as e:
                        pass
            
            elapsed = (datetime.now() - start_time).total_seconds()
            print(f"\n--- Scan Complete: {signals_found} total signals, {high_quality_signals} high-quality in {elapsed:.1f}s ---")
            print(f"Daily orders: {daily_order_count}/{MAX_DAILY_ORDERS}")
            
            if test_once:
                print("\n📊 Quality Summary:")
                print(f"   Total signals found: {signals_found}")
                print(f"   High quality (>{MIN_QUALITY_SCORE}%): {high_quality_signals}")
                print(f"   Trade execution rate: {high_quality_signals/signals_found*100 if signals_found else 0:.1f}%")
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
    
    parser = argparse.ArgumentParser(description="BOT 6 - EMA Crossback Continuation Strategy (Quality Focused)")
    parser.add_argument('--test-now', action='store_true', 
                       help='Run one scan immediately and exit (test mode)')
    parser.add_argument('--ticker', type=str, 
                       help='Single ticker to test (bypasses universe building)')
    parser.add_argument('--universe-size', type=int, default=MAX_UNIVERSE_SIZE,
                       help=f'Maximum universe size (default: {MAX_UNIVERSE_SIZE})')
    parser.add_argument('--force-refresh', action='store_true',
                       help='Force refresh of ticker cache')
    parser.add_argument('--min-quality', type=int, default=MIN_QUALITY_SCORE,
                       help=f'Minimum quality score to trade (default: {MIN_QUALITY_SCORE})')
    
    args = parser.parse_args()
    
    if args.universe_size:
        MAX_UNIVERSE_SIZE = args.universe_size
    
    if args.min_quality:
        MIN_QUALITY_SCORE = args.min_quality
    
    if args.force_refresh:
        if os.path.exists(TICKER_CACHE_FILE):
            os.remove(TICKER_CACHE_FILE)
            print("🗑️ Cache cleared, will fetch fresh tickers")
    
    if args.ticker:
        universe = [args.ticker.upper()]
        print(f"Testing single ticker: {universe[0]}")
    else:
        print("Building quality-focused trading universe...")
        universe = build_universe()
        if not universe:
            print("❌ Failed to build universe. Please check your internet connection.")
            exit(1)
    
    main_loop(universe, test_once=args.test_now)
