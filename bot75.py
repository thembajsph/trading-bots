#!/usr/bin/env python3
"""
kotegawa_options_bot5.py

Kotegawa Options Trading Bot 5 - Enhanced with Caching & Reliability
- Improved ticker sources with caching
- Enhanced sentiment analysis with persistence
- Better error handling and rate limiting
- Advanced momentum and reversal detection
- Full IBKR integration with professional risk management
- NEW: Instant Telegram notifications for every trade
- ADDED: Time delays (1-2 seconds) between requests and comprehensive caching
"""

import os
import time
import math
import random
import traceback
import requests
import yfinance as yf
import pandas as pd
import numpy as np
from io import StringIO
from datetime import datetime, timedelta
from concurrent.futures import ThreadPoolExecutor, as_completed
from ib_insync import IB, Stock, Option, LimitOrder, StopOrder, MarketOrder
import warnings
from bs4 import BeautifulSoup
import json
from functools import lru_cache
from typing import Optional, Dict, Any, List
warnings.filterwarnings('ignore')

# ========== ENHANCED CONFIGURATION ========== #
CHEAP_OPTION_THRESHOLD = 0.60
STRIKE_DISTANCE_MIN = 0.30
STRIKE_DISTANCE_MAX = 0.90
MIN_IV_THRESHOLD = 0.35
THREADS = 15 #15  # Optimized for performance
MAX_RETRIES = 3
MIN_STOCK_PRICE = 5.00
MAX_STOCK_PRICE = 200.00
MIN_OPTION_VOLUME = 1000
MIN_OPTION_PRICE = 0.10

# Enhanced Trading Config
REFRESH_MINUTES = 15
MAX_DAILY_ORDERS = 12
CASH_PER_TRADE = 800
MAX_CONTRACTS_PER_TRADE = 4
RISK_PER_TRADE = 0.012  # 1.2% risk per trade

# Request Delays Configuration
MIN_REQUEST_DELAY = 2.0  # seconds
MAX_REQUEST_DELAY = 3.0  # seconds
TICKER_DELAY = 0.1  # Delay between ticker processing

# Cache Configuration
CACHE_TTL_SECONDS = 300  # 5 minutes for price data
SENTIMENT_CACHE_TTL = 3600  # 1 hour for sentiment data
MAX_CACHE_SIZE = 1000

# IBKR Config
IB_HOST = "127.0.0.1"
IB_PORT = 4002
IB_CLIENT_ID = 2700  # Unique client ID for Bot 5

# Telegram Notification Config
TELEGRAM_BOT_TOKEN = "8202302370:AAFwTjxvaXaSzbm1JROcWIjrExFgyY9u0fE"
TELEGRAM_CHAT_ID = "1940086684"
TELEGRAM_API_URL = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"

# Enhanced Caching
TICKER_CACHE_FILE = "bot5_tickers_cache.csv"
SENTIMENT_CACHE_FILE = "bot5_sentiment_cache.json"
LOG_FILE = "kotegawa_bot5_log.csv"

# Headers to avoid blocking
HEADERS = {
    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36',
    'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,image/webp,*/*;q=0.8',
    'Accept-Language': 'en-US,en;q=0.5',
    'Connection': 'keep-alive',
}
# ============================================ #

# -----------------------
# GLOBALS
# -----------------------
session = requests.Session()
session.headers.update(HEADERS)
ib = IB()
daily_order_count = 0
_last_request_time = 0

# Cache storage with timestamps
_data_cache: Dict[str, Dict[str, Any]] = {}
_yf_cache: Dict[str, Dict[str, Any]] = {}

# -----------------------
# CACHE & DELAY UTILITIES
# -----------------------
def add_request_delay():
    """Add random delay between requests to avoid rate limiting"""
    global _last_request_time
    now = time.time()
    if _last_request_time > 0:
        elapsed = now - _last_request_time
        if elapsed < MIN_REQUEST_DELAY:
            time.sleep(MIN_REQUEST_DELAY - elapsed + random.uniform(0, 0.3))
    
    delay = random.uniform(MIN_REQUEST_DELAY, MAX_REQUEST_DELAY)
    time.sleep(delay)
    _last_request_time = time.time()

def get_cached_data(key: str, cache_dict: Dict = None) -> Optional[Any]:
    """Get data from cache if not expired"""
    if cache_dict is None:
        cache_dict = _data_cache
    
    if key in cache_dict:
        cached_item = cache_dict[key]
        if time.time() - cached_item['timestamp'] < CACHE_TTL_SECONDS:
            return cached_item['data']
        else:
            # Remove expired cache entry
            del cache_dict[key]
    return None

def set_cached_data(key: str, data: Any, cache_dict: Dict = None, ttl: int = None):
    """Store data in cache with timestamp"""
    if cache_dict is None:
        cache_dict = _data_cache
    
    if ttl is None:
        ttl = CACHE_TTL_SECONDS
    
    # Limit cache size
    if len(cache_dict) >= MAX_CACHE_SIZE:
        # Remove oldest entries (first 10% of cache)
        keys_to_remove = list(cache_dict.keys())[:MAX_CACHE_SIZE // 10]
        for k in keys_to_remove:
            del cache_dict[k]
    
    cache_dict[key] = {
        'data': data,
        'timestamp': time.time(),
        'ttl': ttl
    }

def clear_expired_cache():
    """Clear expired cache entries"""
    current_time = time.time()
    expired_keys = []
    
    for key, value in _data_cache.items():
        if current_time - value['timestamp'] > value.get('ttl', CACHE_TTL_SECONDS):
            expired_keys.append(key)
    
    for key in expired_keys:
        del _data_cache[key]
    
    if expired_keys:
        print(f"🗑️ Cleared {len(expired_keys)} expired cache entries")

# -----------------------
# TELEGRAM NOTIFICATION FUNCTION
# -----------------------
def send_telegram_notification(trade_data):
    """
    Send instant Telegram notification for trade execution in Bot 5
    """
    try:
        # Format the trade data
        compact_message = (
            f"{trade_data['ticker']}  {trade_data['sentiment']}  {trade_data['option_type']}    "
            f"{trade_data['strike']}   {trade_data['entry_price']}   {trade_data['volume']}  "
            f"{trade_data['open_interest']}  {trade_data['iv']}         {trade_data['stock_price']}     "
            f"{trade_data['target_price']}"
        )
        
        enhanced_message = (
            f"🤖 BOT 5 TRADE EXECUTED\n\n"
            f"Symbol: {trade_data['ticker']}\n"
            f"Direction: {trade_data['sentiment']} {trade_data['option_type']}\n"
            f"Strike: ${trade_data['strike']}\n"
            f"Entry: ${trade_data['entry_price']}\n"
            f"Volume: {trade_data['volume']:,}\n"
            f"OI: {trade_data['open_interest']:,}\n"
            f"IV: {trade_data['iv']}\n"
            f"Contracts: {trade_data['contracts']}\n"
            f"Stock: ${trade_data['stock_price']}\n"
            f"Target: ${trade_data['target_price']}\n"
            f"Stop: ${trade_data['stop_price']}\n\n"
            f"Vol/OI: {trade_data.get('vol_oi_ratio', 0):.2f}\n"
            f"Timestamp: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}"
        )
        
        payload = {
            'chat_id': TELEGRAM_CHAT_ID,
            'text': compact_message + "\n\n" + enhanced_message,
            'parse_mode': 'HTML'
        }
        
        add_request_delay()  # Add delay before Telegram request
        response = requests.post(TELEGRAM_API_URL, data=payload, timeout=10)
        
        if response.status_code == 200:
            print(f"✅ Telegram notification sent for Bot 5: {trade_data['ticker']}")
        else:
            print(f"⚠️ Failed to send Telegram notification: {response.status_code}")
            
    except Exception as e:
        print(f"❌ Telegram notification error in Bot 5: {e}")

# -----------------------
# ENHANCED CACHING SYSTEM
# -----------------------
def load_sentiment_cache():
    """Load sentiment cache with timestamp validation"""
    if os.path.exists(SENTIMENT_CACHE_FILE):
        try:
            with open(SENTIMENT_CACHE_FILE, 'r') as f:
                cache = json.load(f)
                current_time = time.time()
                # Filter out expired entries
                valid_cache = {}
                for k, v in cache.items():
                    if current_time - v.get('timestamp', 0) < SENTIMENT_CACHE_TTL:
                        valid_cache[k] = v
                print(f"📁 Loaded {len(valid_cache)} valid sentiment cache entries")
                return valid_cache
        except Exception as e:
            print(f"⚠️ Failed to load sentiment cache: {e}")
    return {}

def save_sentiment_cache(cache):
    """Save sentiment cache to file"""
    try:
        with open(SENTIMENT_CACHE_FILE, 'w') as f:
            json.dump(cache, f, indent=2)
    except Exception as e:
        print(f"⚠️ Failed to save sentiment cache: {e}")

SENTIMENT_CACHE = load_sentiment_cache()

# -----------------------
# ENHANCED UTILITIES WITH DELAYS
# -----------------------
def log_row(row):
    """Enhanced logging with more detailed trade information"""
    header = ['timestamp', 'action', 'symbol', 'option_type', 'strike', 'expiry', 
              'contracts', 'entry_price', 'stop_price', 'target_price', 'iv', 
              'volume', 'oi', 'vol_oi_ratio', 'note']
    
    if not os.path.exists(LOG_FILE):
        with open(LOG_FILE, 'w', newline='') as f:
            f.write(",".join(header) + "\n")
    
    with open(LOG_FILE, 'a', newline='') as f:
        f.write(",".join([str(x) for x in row]) + "\n")

def fetch_with_retries(url, max_retries=MAX_RETRIES, timeout=15):
    """Enhanced fetch with better error handling and delays"""
    for attempt in range(max_retries):
        try:
            add_request_delay()  # Add delay before each request
            response = session.get(url, timeout=timeout)
            response.raise_for_status()
            return response
        except Exception as e:
            print(f"⚠️ Retry {attempt + 1}/{max_retries} failed for {url}: {e}")
            if attempt < max_retries - 1:
                time.sleep(2 ** attempt)  # Exponential backoff
    raise Exception(f"❌ Failed after {max_retries} retries: {url}")

# -----------------------
# CACHED YAHOO FINANCE FUNCTIONS
# -----------------------
@lru_cache(maxsize=100)
def fetch_yf_history_cached(ticker, period="21d"):
    """Cached version of yfinance history fetch"""
    cache_key = f"yf_history_{ticker}_{period}"
    cached = get_cached_data(cache_key, _yf_cache)
    
    if cached is not None:
        return cached.copy()
    
    try:
        add_request_delay()
        stock = yf.Ticker(ticker)
        df = stock.history(period=period)
        
        if not df.empty:
            set_cached_data(cache_key, df.copy(), _yf_cache)
        
        return df
    except Exception as e:
        print(f"⚠️ YF history fetch error for {ticker}: {e}")
        return pd.DataFrame()

@lru_cache(maxsize=50)
def fetch_yf_options_cached(ticker, expiry):
    """Cached version of yfinance options chain fetch"""
    cache_key = f"yf_options_{ticker}_{expiry}"
    cached = get_cached_data(cache_key, _yf_cache)
    
    if cached is not None:
        return cached.copy()
    
    try:
        add_request_delay()
        stock = yf.Ticker(ticker)
        chain = stock.option_chain(expiry)
        
        # Store both calls and puts
        result = {
            'calls': chain.calls.copy() if hasattr(chain, 'calls') else pd.DataFrame(),
            'puts': chain.puts.copy() if hasattr(chain, 'puts') else pd.DataFrame()
        }
        
        set_cached_data(cache_key, result, _yf_cache, ttl=180)  # 3 minutes for options data
        
        return result
    except Exception as e:
        print(f"⚠️ YF options fetch error for {ticker}: {e}")
        return {'calls': pd.DataFrame(), 'puts': pd.DataFrame()}

# -----------------------
# ENHANCED TICKER UNIVERSE WITH CACHING
# -----------------------
def load_index_components():
    """Enhanced index component loading with multiple sources and delays"""
    sources = {
        "S&P 500": "https://en.wikipedia.org/wiki/List_of_S%26P_500_companies",
        "Dow Jones": "https://en.wikipedia.org/wiki/Dow_Jones_Industrial_Average", 
        "NASDAQ-100": "https://en.wikipedia.org/wiki/NASDAQ-100",
        "Russell 2000": "https://en.wikipedia.org/wiki/Russell_2000_Index"
    }
    
    tickers = {}
    for name, url in sources.items():
        try:
            print(f"📡 Loading {name} components...")
            response = fetch_with_retries(url)
            soup = BeautifulSoup(response.content, 'html.parser')
            
            # Try multiple table selectors
            tables = soup.find_all('table', {'class': 'wikitable'})
            if not tables:
                tables = soup.find_all('table')
            
            for table in tables:
                df = pd.read_html(StringIO(str(table)))[0]
                # Try different column names for symbols
                symbol_columns = ['Symbol', 'Ticker', 'Company', 'Security']
                for col in symbol_columns:
                    if col in df.columns:
                        for symbol in df[col].dropna().astype(str):
                            clean_symbol = symbol.replace(".", "-").strip().upper()
                            if (clean_symbol and len(clean_symbol) <= 5 and 
                                clean_symbol.isalpha() and clean_symbol != 'NAN'):
                                tickers[clean_symbol] = f"Index - {name}"
                        print(f"✅ Loaded {len(df)} symbols from {name}")
                        break
                break  # Process only first valid table per page
                
            time.sleep(random.uniform(1.0, 2.0))  # Rate limiting between sources
            
        except Exception as e:
            print(f"⚠️ Failed to load {name}: {e}")
    
    return tickers

def fetch_all_us_tickers():
    """Enhanced ticker fetching with better caching and delays"""
    # Check cache validity
    if os.path.exists(TICKER_CACHE_FILE):
        cache_time = datetime.fromtimestamp(os.path.getmtime(TICKER_CACHE_FILE))
        if (datetime.now() - cache_time).days < 1:  # Refresh daily
            print(f"🗂 Using cached tickers from {TICKER_CACHE_FILE}")
            try:
                df_cache = pd.read_csv(TICKER_CACHE_FILE)
                if 'Symbol' in df_cache.columns and 'Sector' in df_cache.columns:
                    tickers = dict(zip(df_cache['Symbol'], df_cache['Sector']))
                    print(f"✅ Loaded {len(tickers)} tickers from cache")
                    return tickers
            except Exception as e:
                print(f"⚠️ Cache load failed: {e}")

    print("🔄 Fetching fresh ticker data with delays...")
    tickers = {}

    # NASDAQ Listed
    try:
        print("📡 Fetching NASDAQ tickers...")
        url = "https://www.nasdaqtrader.com/dynamic/SymDir/nasdaqlisted.txt"
        response = fetch_with_retries(url)
        df_nasdaq = pd.read_csv(StringIO(response.text), sep='|')
        df_nasdaq = df_nasdaq[df_nasdaq['Test Issue'] == 'N']
        
        for symbol in df_nasdaq['Symbol'].dropna().astype(str):
            clean_symbol = symbol.strip().upper()
            if clean_symbol and clean_symbol != 'NAN':
                tickers[clean_symbol] = "NASDAQ"
        print(f"✅ Loaded {len(df_nasdaq)} NASDAQ tickers")
        
    except Exception as e:
        print(f"❌ NASDAQ fetch failed: {e}")

    # Add delay between exchanges
    time.sleep(random.uniform(1.5, 2.5))

    # NYSE/AMEX 
    try:
        print("📡 Fetching NYSE/AMEX tickers...")
        url = "https://www.nasdaqtrader.com/dynamic/SymDir/otherlisted.txt"
        response = fetch_with_retries(url)
        df_other = pd.read_csv(StringIO(response.text), sep='|')
        df_other = df_other[df_other['Test Issue'] == 'N']
        
        for symbol in df_other['ACT Symbol'].dropna().astype(str):
            clean_symbol = symbol.strip().upper()
            if clean_symbol and clean_symbol != 'NAN':
                tickers[clean_symbol] = "NYSE/AMEX"
        print(f"✅ Loaded {len(df_other)} NYSE/AMEX tickers")
        
    except Exception as e:
        print(f"❌ NYSE/AMEX fetch failed: {e}")

    # Add delay before index components
    time.sleep(random.uniform(1.0, 2.0))

    # Add index components
    print("📡 Loading index components...")
    index_tickers = load_index_components()
    tickers.update(index_tickers)

    # Add major ETFs
    major_etfs = {
        'SPY': 'ETF', 'QQQ': 'ETF', 'DIA': 'ETF', 'IWM': 'ETF',
        'VOO': 'ETF', 'IVV': 'ETF', 'VTI': 'ETF', 'XLF': 'ETF',
        'XLE': 'ETF', 'XLK': 'ETF', 'XLV': 'ETF', 'XLI': 'ETF',
        'GLD': 'ETF', 'SLV': 'ETF', 'USO': 'ETF', 'TLT': 'ETF'
    }
    tickers.update(major_etfs)

    print(f"✅ Total unique tickers: {len(tickers)}")

    # Save enhanced cache
    df_cache = pd.DataFrame(list(tickers.items()), columns=["Symbol", "Sector"])
    df_cache.to_csv(TICKER_CACHE_FILE, index=False)
    print(f"💾 Ticker cache saved to {TICKER_CACHE_FILE}")

    return tickers

# -----------------------
# ENHANCED SENTIMENT ANALYSIS WITH CACHING
# -----------------------
def get_sentiment(ticker):
    """Enhanced sentiment analysis with caching, delays, and fallbacks"""
    # Check cache first
    cached = SENTIMENT_CACHE.get(ticker)
    if cached and (time.time() - cached.get('timestamp', 0) < SENTIMENT_CACHE_TTL):
        sentiment = cached['sentiment']
        current_price = cached.get('price', 0)
        sma_20 = cached.get('sma_20', 0)
        print(f"📈 {ticker} [CACHE]: {sentiment} (Price: ${current_price:.2f}, SMA20: ${sma_20:.2f})")
        return sentiment
    
    for attempt in range(MAX_RETRIES):
        try:
            # Add delay before each attempt
            time.sleep(random.uniform(1.0, 2.0))
            
            # Use cached YF data fetch
            df = fetch_yf_history_cached(ticker, period="21d")
            
            if len(df) < 20:
                print(f"⚠️ Insufficient data for {ticker}")
                sentiment = "Unknown"
                current_price = 0
                sma_20 = 0
            else:
                # Enhanced sentiment: price vs 20-day SMA
                sma_20 = df['Close'].rolling(20).mean().iloc[-1]
                current_price = df['Close'].iloc[-1]
                
                # Additional momentum check
                price_5d_ago = df['Close'].iloc[-5] if len(df) >= 5 else current_price
                momentum = (current_price - price_5d_ago) / price_5d_ago * 100
                
                if current_price > sma_20 and momentum > 0:
                    sentiment = "Bullish"
                elif current_price < sma_20 and momentum < 0:
                    sentiment = "Bearish"
                else:
                    sentiment = "Neutral"
            
            # Update cache
            SENTIMENT_CACHE[ticker] = {
                'sentiment': sentiment,
                'timestamp': time.time(),
                'price': current_price,
                'sma_20': sma_20
            }
            save_sentiment_cache(SENTIMENT_CACHE)
            
            print(f"📈 {ticker}: {sentiment} (Price: ${current_price:.2f}, SMA20: ${sma_20:.2f})")
            return sentiment
            
        except Exception as e:
            print(f"⚠️ Attempt {attempt+1}: Sentiment failed for {ticker}: {e}")
            if attempt < MAX_RETRIES - 1:
                time.sleep(5 * (attempt + 1))  # Exponential backoff
    
    print(f"❌ Failed to get sentiment for {ticker} after {MAX_RETRIES} attempts")
    return "Unknown"

def get_market_sentiment():
    """Enhanced market sentiment with multiple indicators and delays"""
    print("📊 Analyzing comprehensive market sentiment with delays...")
    
    indicators = {
        'SPX': '^GSPC',
        'NASDAQ': 'QQQ', 
        'RUSSELL': 'IWM',
        'VIX': '^VIX'
    }
    
    sentiments = {}
    for name, ticker in indicators.items():
        sentiment = get_sentiment(ticker)
        sentiments[name] = sentiment
        print(f"   {name}: {sentiment}")
        # Add small delay between indicators
        if name != list(indicators.keys())[-1]:  # Not the last one
            time.sleep(random.uniform(0.5, 1.5))
    
    # Determine overall market sentiment
    bullish_count = sum(1 for s in sentiments.values() if s == "Bullish")
    bearish_count = sum(1 for s in sentiments.values() if s == "Bearish")
    total_indicators = len(indicators)
    
    if bullish_count >= total_indicators - 1:  # 4 out of 5 or 5 out of 5
        market_sentiment = "Bullish"
    elif bearish_count >= total_indicators - 1:
        market_sentiment = "Bearish" 
    else:
        market_sentiment = "Neutral"
    
    print(f"🎯 Overall Market Sentiment: {market_sentiment}")
    print(f"   (Bullish: {bullish_count}/{total_indicators}, Bearish: {bearish_count}/{total_indicators})")
    
    return market_sentiment

# -----------------------
# ENHANCED MOMENTUM & REVERSAL DETECTION
# -----------------------
def is_price_change_valid(sentiment, change):
    """Enhanced price change validation"""
    if sentiment == "Bullish":
        return 1.5 <= change <= 4.5  # Slightly wider range
    elif sentiment == "Bearish":
        return -5.5 <= change <= -1.5  # Slightly wider range
    return False

def is_rising_not_reversing(ticker, sentiment):
    """Enhanced momentum detection with reversal avoidance using cached data"""
    try:
        # Use cached data fetch
        stock_data = fetch_yf_history_cached(ticker, period="6d")
        if len(stock_data) < 5:
            return False
            
        recent_prices = stock_data['Close'].tail(5).values
        current_price = recent_prices[-1]
        
        if sentiment == "Bullish":
            # Enhanced bullish checks
            momentum_3day = all(recent_prices[i] > recent_prices[i-1] for i in range(-1, -3, -1))
            no_exhaustion = not (current_price >= 0.11 and recent_prices[-1] <= recent_prices[-2])
            strong_trend = recent_prices[-1] > recent_prices[-3]  # Overall uptrend
            
            return momentum_3day and no_exhaustion and strong_trend
            
        else:  # Bearish
            # Enhanced bearish checks  
            momentum_3day = all(recent_prices[i] < recent_prices[i-1] for i in range(-1, -3, -1))
            strong_trend = recent_prices[-1] < recent_prices[-3]  # Overall downtrend
            
            return momentum_3day and strong_trend
            
    except Exception as e:
        print(f"⚠️ Momentum check failed for {ticker}: {e}")
        return False

# -----------------------
# ENHANCED OPTIONS SCANNING WITH CACHING
# -----------------------
def scan_options(ticker, sentiment, sector):
    """Enhanced options scanning with better filtering and caching"""
    if not ticker:
        return []

    try:
        # Use cached data for stock price
        hist = fetch_yf_history_cached(ticker, period="2d")
        if len(hist) < 2:
            return []

        price = hist['Close'].iloc[-1]
        prev = hist['Close'].iloc[-2]

        if price < MIN_STOCK_PRICE or price > MAX_STOCK_PRICE:
            return []

        change = (price - prev) / prev * 100
        if not is_price_change_valid(sentiment, change):
            return []
            
        # Enhanced momentum check
        if not is_rising_not_reversing(ticker, sentiment):
            return []

        # Get expiries with delay
        add_request_delay()
        stock = yf.Ticker(ticker)
        expiries = stock.options
        if not expiries:
            return []

        nearest_exp = expiries[0]
        
        # Use cached options data
        chain_data = fetch_yf_options_cached(ticker, nearest_exp)
        opts = chain_data['calls'] if sentiment == "Bullish" else chain_data['puts']
        
        if opts.empty:
            return []

        # Enhanced filtering
        valid_opts = opts[(opts['volume'] >= MIN_OPTION_VOLUME) & 
                         (opts['lastPrice'] >= MIN_OPTION_PRICE) &
                         (opts['volume'] >= 2 * opts['openInterest']) &  # Volume > OI
                         (opts['openInterest'] > 100)]  # Minimum OI
        
        if valid_opts.empty:
            return []

        results = []
        for _, r in valid_opts.iterrows():
            iv = r.get("impliedVolatility", 0)
            last_price = r["lastPrice"]
            strike = r["strike"]
            strike_distance = abs(strike - price)

            if (iv >= MIN_IV_THRESHOLD and
                last_price < CHEAP_OPTION_THRESHOLD and
                STRIKE_DISTANCE_MIN <= strike_distance <= STRIKE_DISTANCE_MAX):

                results.append({
                    'ticker': ticker,
                    'type': "CALL" if sentiment == "Bullish" else "PUT",
                    'strike': strike,
                    'price': last_price,
                    'volume': int(r["volume"]),
                    'open_interest': int(r["openInterest"]),
                    'iv': round(iv, 2),
                    'expiry': nearest_exp,
                    'stock_price': round(price, 2),
                    'change_pct': round(change, 2),
                    'sector': sector,
                    'vol_oi_ratio': round(r["volume"] / r["openInterest"], 2) if r["openInterest"] > 0 else 0,
                    'sentiment': sentiment
                })

        return results

    except Exception as e:
        print(f"⚠️ Options scan error for {ticker}: {e}")
        return []

# -----------------------
# ENHANCED RISK MANAGEMENT
# -----------------------
def calculate_option_position_size(account_value, option_price, iv):
    """Enhanced position sizing with IV consideration"""
    max_risk_amount = account_value * RISK_PER_TRADE
    
    if option_price <= 0:
        return 0
    
    # Adjust for IV - be more conservative with high IV
    iv_adjustment = 1.0
    if iv > 0.8:  # Very high IV
        iv_adjustment = 0.7
    elif iv > 0.6:  # High IV
        iv_adjustment = 0.8
    elif iv > 0.4:  # Moderate IV
        iv_adjustment = 0.9
    
    adjusted_risk = max_risk_amount * iv_adjustment
    contracts = int(adjusted_risk / option_price)
    contracts = min(contracts, MAX_CONTRACTS_PER_TRADE)
    
    return max(1, contracts)

def calculate_option_targets(option_price, option_type, iv):
    """Enhanced target calculation with IV adjustment"""
    # Base targets
    if option_price < 0.50:
        profit_multiplier = 1.8  # 80% target
        stop_multiplier = 0.6    # 40% stop
    else:
        profit_multiplier = 1.5  # 50% target  
        stop_multiplier = 0.7    # 30% stop
    
    # Adjust for IV - wider stops for high IV
    if iv > 0.7:
        stop_multiplier *= 0.9  # Tighter stops for high IV
    
    target_price = round(option_price * profit_multiplier, 2)
    stop_price = round(option_price * stop_multiplier, 2)
    
    return target_price, stop_price

# -----------------------
# ENHANCED IBKR INTEGRATION WITH DELAYS
# -----------------------
def connect_ib(max_attempts=5):
    """Enhanced IB connection with better error handling and delays"""
    delay = 2
    attempts = 0
    while attempts < max_attempts:
        attempts += 1
        try:
            if ib.isConnected():
                print("✅ Already connected to IB")
                return True
                
            print(f"🔗 Connecting to IB (attempt {attempts}/{max_attempts})...")
            time.sleep(random.uniform(0.5, 1.5))  # Add delay before connection attempt
            ib.connect(IB_HOST, IB_PORT, clientId=IB_CLIENT_ID, timeout=15)
            
            if ib.isConnected():
                try:
                    ib.reqMarketDataType(1)  # Live data
                except Exception:
                    pass
                print("✅ Successfully connected to IB for options trading")
                return True
                
        except Exception as e:
            print(f"⚠️ IB connection attempt {attempts} failed: {e}")
            if attempts < max_attempts:
                time.sleep(delay)
                delay = min(delay * 1.5, 30)  # Exponential backoff with cap
    
    print("❌ Failed to connect to IB after all attempts")
    return False

def create_option_contract(ticker, strike, right, expiry):
    """Enhanced contract creation with validation and delay"""
    try:
        # Add small delay before contract creation
        time.sleep(random.uniform(0.1, 0.3))
        
        # Convert expiry to IB format
        if isinstance(expiry, str):
            expiry_date = expiry.replace('-', '')
        else:
            expiry_date = expiry.strftime('%Y%m%d')
        
        contract = Option(ticker, 'SMART', 'USD', strike, right, expiry_date)
        ib.qualifyContracts(contract)
        
        # Additional validation
        if not contract.conId:
            print(f"❌ Invalid contract for {ticker}")
            return None
            
        return contract
        
    except Exception as e:
        print(f"❌ Contract creation failed for {ticker}: {e}")
        return None

def place_option_trade(option_signal, account_value):
    """Enhanced option trading with better execution, delays, and Telegram notifications"""
    global daily_order_count
    
    if daily_order_count >= MAX_DAILY_ORDERS:
        print("❌ Daily order limit reached")
        return False
    
    ticker = option_signal['ticker']
    option_type = option_signal['type']
    strike = option_signal['strike']
    expiry = option_signal['expiry']
    option_price = option_signal['price']
    iv = option_signal['iv']
    
    # Enhanced position sizing
    contracts = calculate_option_position_size(account_value, option_price, iv)
    
    if contracts <= 0:
        print(f"❌ Invalid position size for {ticker}")
        return False
    
    # Add delay before creating contract
    time.sleep(random.uniform(0.2, 0.5))
    
    # Create contract
    right = 'C' if option_type == "CALL" else 'P'
    contract = create_option_contract(ticker, strike, right, expiry)
    
    if not contract:
        return False
    
    # Get real-time pricing with delay
    try:
        print(f"📊 Getting real-time quote for {ticker}...")
        time.sleep(random.uniform(0.3, 0.7))
        tick = ib.reqMktData(contract, '', False, False)
        
        # Wait for data with timeout
        start_time = time.time()
        while (time.time() - start_time) < 10:  # 10 second timeout
            if hasattr(tick, 'ask') and tick.ask is not None:
                break
            time.sleep(0.5)
        
        if hasattr(tick, 'ask') and tick.ask is not None:
            limit_price = round(tick.ask, 2)  # Use ask for BUY
            print(f"💡 Real-time quote: Bid=${tick.bid}, Ask=${tick.ask}")
        else:
            print("⚠️ No real-time quote, using scanned price")
            limit_price = round(option_price, 2)
            
        ib.cancelMktData(tick)
        
    except Exception as e:
        print(f"⚠️ Quote failed for {ticker}: {e}")
        limit_price = round(option_price, 2)
    
    # Enhanced target calculation
    target_price, stop_price = calculate_option_targets(limit_price, option_type, iv)
    
    # Place order with delay
    order = LimitOrder('BUY', contracts, limit_price)
    
    try:
        print(f"📈 Placing {option_type} order: {ticker} {strike} {option_type} "
              f"@ ${limit_price} x {contracts} contracts")
        
        time.sleep(random.uniform(0.5, 1.0))  # Delay before placing order
        trade = ib.placeOrder(contract, order)
        
        # Monitor order execution
        execution_timeout = 30  # seconds
        start_time = time.time()
        
        while (time.time() - start_time) < execution_timeout:
            if hasattr(trade, 'orderStatus') and trade.orderStatus.status in ['Filled', 'Cancelled']:
                break
            time.sleep(1)
        
        # Check result
        if (hasattr(trade, 'orderStatus') and 
            trade.orderStatus.status == 'Filled' and
            hasattr(trade.orderStatus, 'avgFillPrice')):
            
            filled_price = trade.orderStatus.avgFillPrice
            daily_order_count += 1
            
            # Enhanced logging
            note = (f"IV:{iv} Vol:{option_signal['volume']} OI:{option_signal['open_interest']} "
                   f"Vol/OI:{option_signal['vol_oi_ratio']:.2f}")
            
            log_row([
                datetime.now().isoformat(),
                'OPTION_BUY',
                ticker,
                option_type,
                strike,
                expiry,
                contracts,
                filled_price,
                stop_price,
                target_price,
                iv,
                option_signal['volume'],
                option_signal['open_interest'],
                option_signal['vol_oi_ratio'],
                note
            ])
            
            print(f"✅ OPTION EXECUTED: {ticker} {option_type} {strike} | "
                  f"Contracts: {contracts} | Entry: ${filled_price} | "
                  f"Target: ${target_price} | Stop: ${stop_price}")
            
            # SEND TELEGRAM NOTIFICATION
            trade_data = {
                'ticker': ticker,
                'sentiment': option_signal['sentiment'],
                'option_type': option_type,
                'strike': strike,
                'entry_price': filled_price,
                'volume': option_signal['volume'],
                'open_interest': option_signal['open_interest'],
                'iv': iv,
                'contracts': contracts,
                'stock_price': option_signal['stock_price'],
                'target_price': target_price,
                'stop_price': stop_price,
                'vol_oi_ratio': option_signal['vol_oi_ratio']
            }
            send_telegram_notification(trade_data)
            
            return True
            
        else:
            print(f"❌ Order not filled for {ticker}, cancelling...")
            ib.cancelOrder(order)
            return False
            
    except Exception as e:
        print(f"❌ Order placement failed for {ticker}: {e}")
        return False

# -----------------------
# ENHANCED PROGRESS TRACKING
# -----------------------
class EnhancedProgressTracker:
    def __init__(self, total):
        self.total = total
        self.scanned = 0
        self.found = 0
        self.start_time = time.time()
    
    def update(self, found_count=0):
        self.scanned += 1
        self.found += found_count
        
        if self.scanned % 25 == 0 or self.scanned == self.total:
            elapsed = time.time() - self.start_time
            rate = self.scanned / elapsed if elapsed > 0 else 0
            eta = (self.total - self.scanned) / rate if rate > 0 else 0
            
            print(f"⏳ [{self.scanned}/{self.total}] Found {self.found} | "
                  f"Rate: {rate:.1f}/sec | ETA: {eta:.0f}s")

# -----------------------
# MAIN TRADING LOOP WITH CACHE MANAGEMENT
# -----------------------
def main_loop(test_once=False):
    """Enhanced main trading loop with cache and delay management"""
    global daily_order_count
    
    print("🤖 KOTEGAWA OPTIONS BOT 5 - Enhanced Edition with Caching")
    print("="*60)
    print(f"Request Delays: {MIN_REQUEST_DELAY}-{MAX_REQUEST_DELAY} seconds")
    print(f"Cache TTL: {CACHE_TTL_SECONDS} seconds")
    print(f"Sentiment Cache TTL: {SENTIMENT_CACHE_TTL} seconds")
    
    # Connect to IBKR
    if not connect_ib():
        print("❌ Cannot proceed without IB connection")
        return
    
    account_value = 100000
    consecutive_losses = 0
    
    try:
        while True:
            start_time = datetime.now()
            print(f"\n🔄 Enhanced Scan started at {start_time.strftime('%Y-%m-%d %H:%M:%S')}")
            
            # Clear expired cache entries
            clear_expired_cache()
            
            # Get market sentiment for THIS scan
            market_sentiment = get_market_sentiment()
            
            if market_sentiment == "Neutral":
                print("⚠️ Market is neutral - no clear trading direction")
                print(f"💤 Waiting {REFRESH_MINUTES} minutes for next scan...")
                if test_once:
                    print("🧪 Test mode completed - exiting")
                    break
                time.sleep(REFRESH_MINUTES * 60)
                continue  # Skip this scan and continue to next iteration
            
            # Load tickers for THIS scan
            tickers = fetch_all_us_tickers()
            total_tickers = len(tickers)
            
            print(f"\n🔍 Scanning {total_tickers} tickers for {market_sentiment} opportunities...")
            print(f"🎯 Filters: Price <${CHEAP_OPTION_THRESHOLD}, IV>{MIN_IV_THRESHOLD}, Vol>{MIN_OPTION_VOLUME}")
            print(f"⚡ Threads: {THREADS}, Max Orders: {MAX_DAILY_ORDERS}")
            print(f"💾 Cache Stats: {len(_data_cache)} items, {len(_yf_cache)} YF items")
            
            signals_found = 0
            trades_placed = 0
            results = []
            
            # Enhanced scanning with progress tracking
            tracker = EnhancedProgressTracker(total_tickers)
            
            with ThreadPoolExecutor(max_workers=THREADS) as executor:
                futures = {
                    executor.submit(scan_options, symbol, market_sentiment, sector): symbol 
                    for symbol, sector in tickers.items()
                }
                
                for future in as_completed(futures):
                    symbol = futures[future]
                    try:
                        option_signals = future.result()
                        if option_signals:
                            results.extend(option_signals)
                            signals_found += len(option_signals)
                            tracker.update(len(option_signals))
                        else:
                            tracker.update()
                    except Exception as e:
                        tracker.update()
                        print(f"⚠️ Scan error for {symbol}: {e}")
            
            # Process results
            if results:
                df = pd.DataFrame(results)
                df = df.sort_values(["volume", "iv"], ascending=[False, False])
                
                print(f"\n💎 Found {len(results)} qualified opportunities:")
                print(df[['ticker', 'type', 'strike', 'price', 'volume', 'open_interest', 
                         'vol_oi_ratio', 'iv', 'stock_price', 'change_pct']].head(8))
                
                # Trade top opportunities (enhanced selection)
                max_trades = min(3, MAX_DAILY_ORDERS - daily_order_count)
                trades_to_make = df.head(max_trades)
                
                for _, signal in trades_to_make.iterrows():
                    if place_option_trade(signal, account_value):
                        trades_placed += 1
                        
                        # Simple P&L simulation (replace with actual tracking in live trading)
                        if random.random() < 0.65:  # 65% simulated win rate
                            consecutive_losses = 0
                        else:
                            consecutive_losses += 1
                            
                        # Small delay between trades
                        time.sleep(random.uniform(2, 4))
                
            else:
                print("🚫 No qualified options opportunities found")
            
            # Enhanced summary
            duration = (datetime.now() - start_time).total_seconds()
            print(f"\n📊 ENHANCED SCAN SUMMARY:")
            print(f"   Signals Found: {signals_found}")
            print(f"   Trades Placed: {trades_placed}")
            print(f"   Daily Orders: {daily_order_count}/{MAX_DAILY_ORDERS}")
            print(f"   Consecutive Losses: {consecutive_losses}")
            print(f"   Cache Size: {len(_data_cache)} items")
            print(f"   YF Cache Size: {len(_yf_cache)} items")
            print(f"   Scan Duration: {duration:.1f}s")
            
            if test_once:
                print("🧪 Test mode completed - exiting")
                break
                
            print(f"\n💤 Enhanced Bot sleeping {REFRESH_MINUTES} minutes...")
            time.sleep(REFRESH_MINUTES * 60)
            
    except KeyboardInterrupt:
        print("\n🛑 Enhanced Bot stopped by user")
    except Exception as e:
        print(f"❌ Fatal error in enhanced bot: {e}")
        traceback.print_exc()
    finally:
        try:
            ib.disconnect()
            print("🔌 Disconnected from IB")
            
            # Save sentiment cache on exit
            save_sentiment_cache(SENTIMENT_CACHE)
            print("💾 Sentiment cache saved")
        except Exception:
            pass

# -----------------------
# ENTRY POINT
# -----------------------
if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description="Kotegawa Options Bot 5 - Enhanced")
    parser.add_argument('--test-now', action='store_true', help='Run one scan and exit (test mode)')
    parser.add_argument('--clear-cache', action='store_true', help='Clear all cached data before starting')
    args = parser.parse_args()

    print("🤖 UNSUAL WHALES MOMENTUM OPTIONS BOT 5 - Enhanced Edition")
    print("="*60)
    print(f"Strategy: Enhanced cheap options scanning with caching")
    print(f"Filters: Price <${CHEAP_OPTION_THRESHOLD}, IV>{MIN_IV_THRESHOLD}, Vol>{MIN_OPTION_VOLUME}")
    print(f"Risk: {RISK_PER_TRADE*100}% per trade, Max {MAX_CONTRACTS_PER_TRADE} contracts")
    print(f"Request Delays: {MIN_REQUEST_DELAY}-{MAX_REQUEST_DELAY} seconds")
    print(f"Cache: TTL={CACHE_TTL_SECONDS}s, Max Size={MAX_CACHE_SIZE}")
    print(f"Telegram: Instant notifications enabled for Bot 5")
    print("="*60)

    # Clear cache if requested
    if args.clear_cache:
        _data_cache.clear()
        _yf_cache.clear()
        SENTIMENT_CACHE.clear()
        if os.path.exists(SENTIMENT_CACHE_FILE):
            os.remove(SENTIMENT_CACHE_FILE)
        if os.path.exists(TICKER_CACHE_FILE):
            os.remove(TICKER_CACHE_FILE)
        print("🗑️ All caches cleared")
    
    # Add initial delay before starting
    initial_delay = random.uniform(2, 4)
    print(f"⏳ Starting with initial delay of {initial_delay:.1f} seconds...")
    time.sleep(initial_delay)

    if args.test_now:
        main_loop(test_once=True)
    else:
        main_loop(test_once=False)
