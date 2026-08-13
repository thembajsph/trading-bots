#!/usr/bin/env python3
"""
kotegawa_options_bot4.py

Kotegawa Options Trading Bot integrated with IBKR (paper)
- Uses exact scanning logic from provided code
- Automatically trades qualified cheap options with high volume
- Implements market sentiment-based direction (Bullish=CALLs, Bearish=PUTs)
- Full IBKR integration with risk management
- Enhanced: Requires 2:1 volume to OI ratio
- NEW: Instant Telegram notifications for every trade
- ADDED: Time delays (1-2 seconds) between requests and comprehensive caching

FIXES APPLIED:
1. Fixed expiry date format conversion from 'YYYY-MM-DD' to 'YYYYMMDD' for IBKR
2. Added critical price validation to prevent trades with NaN/invalid prices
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
from functools import lru_cache
from typing import Optional, Dict, Any
import json
warnings.filterwarnings('ignore')

# -----------------------
# OPTIONS TRADING CONFIG (Same as provided)
# -----------------------
CHEAP_OPTION_THRESHOLD = 0.60
STRIKE_DISTANCE_MIN = 0.3
STRIKE_DISTANCE_MAX = 0.9
MIN_IV_THRESHOLD = 0.35
THREADS = 6
MAX_RETRIES = 2
MIN_STOCK_PRICE = 5.00
MAX_STOCK_PRICE = 500.00
MIN_OPTION_VOLUME = 1000
MIN_OPTION_PRICE = 0.10

# Request Delays Configuration
MIN_REQUEST_DELAY = 1.0  # seconds
MAX_REQUEST_DELAY = 2.0  # seconds
TICKER_DELAY = 0.1  # Delay between ticker processing

# Cache Configuration
CACHE_TTL_SECONDS = 300  # 5 minutes for price data
SENTIMENT_CACHE_TTL = 1800  # 30 minutes for sentiment data
MAX_CACHE_SIZE = 500
TICKER_CACHE_TTL = 86400  # 24 hours for ticker list

# Trading Config
REFRESH_MINUTES = 15
MAX_DAILY_ORDERS = 15
CASH_PER_TRADE = 1000
MAX_CONTRACTS_PER_TRADE = 5
RISK_PER_TRADE = 0.015  # 1.5% risk per trade

# IBKR Config
IB_HOST = "127.0.0.1"
IB_PORT = 4002
IB_CLIENT_ID = 38  # Different client ID for Bot 4

# Telegram Notification Config
TELEGRAM_BOT_TOKEN = "8517142357:AAEsrfgoUqK8zDVi-zAax8zWJr27tHxkBiI"
TELEGRAM_CHAT_ID = "1940086684"
TELEGRAM_API_URL = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"

# Logging
LOG_FILE = "kotegawa_options_log.csv"

# Cache files
TICKER_CACHE_FILE = "bot4_tickers_cache.csv"
SENTIMENT_CACHE_FILE = "bot4_sentiment_cache.json"

# -----------------------
# GLOBALS
# -----------------------
session = requests.Session()
ib = IB()
daily_order_count = 0
_last_request_time = 0

# Cache storage with timestamps
_data_cache: Dict[str, Dict[str, Any]] = {}
_yf_cache: Dict[str, Dict[str, Any]] = {}

# User agents for web requests (Same as provided)
USER_AGENTS = [
    'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36',
    'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36',
    'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36',
]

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
        if time.time() - cached_item['timestamp'] < cached_item.get('ttl', CACHE_TTL_SECONDS):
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
    Send instant Telegram notification for trade execution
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
            f"🤖 BOT 4 TRADE EXECUTED\n\n"
            f"Symbol: {trade_data['ticker']}\n"
            f"Direction: {trade_data['sentiment']} {trade_data['option_type']}\n"
            f"Strike: ${trade_data['strike']}\n"
            f"Entry Price: ${trade_data['entry_price']}\n"
            f"Volume: {trade_data['volume']}\n"
            f"Open Interest: {trade_data['open_interest']}\n"
            f"IV: {trade_data['iv']}\n"
            f"Contracts: {trade_data['contracts']}\n"
            f"Stock Price: ${trade_data['stock_price']}\n"
            f"Target: ${trade_data['target_price']}\n"
            f"Stop: ${trade_data['stop_price']}\n\n"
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
            print(f"✅ Telegram notification sent: {trade_data['ticker']} {trade_data['option_type']} {trade_data['strike']}")
        else:
            print(f"⚠️ Failed to send Telegram notification: {response.status_code}")
            
    except Exception as e:
        print(f"❌ Telegram notification error: {e}")

# -----------------------
# UTILITIES WITH DELAYS
# -----------------------
def get_random_headers():
    return {
        'User-Agent': random.choice(USER_AGENTS),
        'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,image/webp,*/*;q=0.8',
        'Accept-Language': 'en-US,en;q=0.5',
        'Connection': 'keep-alive',
    }

def log_row(row):
    header = ['timestamp', 'action', 'symbol', 'option_type', 'strike', 'expiry', 
              'contracts', 'entry_price', 'stop_price', 'target_price', 'note']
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
            response = session.get(url, timeout=timeout, headers=get_random_headers())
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
# ENHANCED SENTIMENT CACHING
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
# MARKET DATA & SENTIMENT WITH CACHING
# -----------------------
def get_sentiment(ticker):
    """Determine market sentiment for a ticker with caching"""
    # Check cache first
    cached = SENTIMENT_CACHE.get(ticker)
    if cached and (time.time() - cached.get('timestamp', 0) < SENTIMENT_CACHE_TTL):
        sentiment = cached['sentiment']
        price = cached.get('price', 0)
        sma_20 = cached.get('sma_20', 0)
        print(f"📈 {ticker} [CACHE]: {sentiment} (Price: ${price:.2f}, SMA20: ${sma_20:.2f})")
        return sentiment
    
    for attempt in range(MAX_RETRIES):
        try:
            # Add delay before each attempt
            time.sleep(random.uniform(1.0, 2.0))
            
            # Use cached YF data fetch
            df = fetch_yf_history_cached(ticker, period="21d")
            
            if df.shape[0] < 20: 
                sentiment = "Unknown"
                price = 0
                sma_20 = 0
            else:
                price = df['Close'].iloc[-1]
                sma_20 = df['Close'].rolling(20).mean().iloc[-1]
                sentiment = "Bullish" if price > sma_20 else "Bearish"
            
            # Update cache
            SENTIMENT_CACHE[ticker] = {
                'sentiment': sentiment,
                'timestamp': time.time(),
                'price': price,
                'sma_20': sma_20
            }
            
            print(f"📈 {ticker}: {sentiment} (Price: ${price:.2f}, SMA20: ${sma_20:.2f})")
            return sentiment
            
        except Exception as e:
            print(f"⚠️ Attempt {attempt+1}: Sentiment failed for {ticker}: {e}")
            if attempt < MAX_RETRIES - 1:
                time.sleep(2 * (attempt + 1))
    
    print(f"❌ Failed to get sentiment for {ticker} after {MAX_RETRIES} attempts")
    return "Unknown"

def get_market_sentiment():
    """Get overall market sentiment with delays"""
    print("📊 Determining market sentiment with delays...")
    
    tickers = ['^GSPC', 'QQQ', 'IWM']
    sentiments = {}
    
    for ticker in tickers:
        sentiment = get_sentiment(ticker)
        sentiments[ticker] = sentiment
        print(f"   {ticker}: {sentiment}")
        
        # Add small delay between indicators
        if ticker != tickers[-1]:  # Not the last one
            time.sleep(random.uniform(0.5, 1.5))
    
    # Determine overall market sentiment
    spx = sentiments.get('^GSPC', 'Unknown')
    qqq = sentiments.get('QQQ', 'Unknown')
    iwm = sentiments.get('IWM', 'Unknown')
    
    if spx == "Bullish" and qqq == "Bullish" and iwm == "Bullish":
        market_sentiment = "Bullish"
    elif spx == "Bearish" and qqq == "Bearish" and iwm == "Bearish":
        market_sentiment = "Bearish"
    else:
        market_sentiment = "Neutral"
        
    print(f"Market Sentiment: SPX={spx}, QQQ={qqq}, IWM={iwm} -> {market_sentiment}")
    return market_sentiment

def is_price_change_valid(sentiment, change):
    """Validate price change based on sentiment"""
    if sentiment == "Bullish":
        return 1.5 <= change <= 4
    elif sentiment == "Bearish":
        return -5 <= change <= -2
    return False

def is_rising_not_reversing(ticker, sentiment):
    """Check if stock shows consistent momentum using cached data"""
    try:
        # Use cached data fetch
        stock_data = fetch_yf_history_cached(ticker, period="5d")
        if len(stock_data) < 5:
            return False
            
        recent_prices = stock_data['Close'].tail(5).values
        
        if sentiment == "Bullish":
            return (recent_prices[-1] > recent_prices[-2] > recent_prices[-3])
        else:  # Bearish
            return (recent_prices[-1] < recent_prices[-2] < recent_prices[-3])
            
    except Exception as e:
        print(f"⚠️ Momentum check failed for {ticker}: {e}")
        return False

# -----------------------
# TICKER UNIVERSE WITH CACHING
# -----------------------
def fetch_all_us_tickers():
    """Fetch comprehensive US ticker list with caching"""
    # Check cache validity
    if os.path.exists(TICKER_CACHE_FILE):
        cache_time = datetime.fromtimestamp(os.path.getmtime(TICKER_CACHE_FILE))
        if (datetime.now() - cache_time).total_seconds() < TICKER_CACHE_TTL:
            print(f"🗂 Using cached tickers from {TICKER_CACHE_FILE}")
            try:
                df_cache = pd.read_csv(TICKER_CACHE_FILE)
                if 'Symbol' in df_cache.columns and 'Sector' in df_cache.columns:
                    tickers = dict(zip(df_cache['Symbol'], df_cache['Sector']))
                    print(f"✅ Loaded {len(tickers)} tickers from cache")
                    return tickers
            except Exception as e:
                print(f"⚠️ Cache load failed: {e}")

    print("🔄 Fetching fresh US ticker data with delays...")
    
    all_tickers = {}
    
    # Financial Modeling Prep
    print("📡 Using Financial Modeling Prep API...")
    fmp_tickers = fetch_fmp_tickers()
    all_tickers.update(fmp_tickers)
    
    # Wikipedia components
    print("📡 Fetching index components from Wikipedia...")
    wiki_tickers = fetch_wikipedia_index_components()
    all_tickers.update(wiki_tickers)
    
    # Major ETFs and indices
    indices_etfs = {
        'SPY': 'ETF', 'QQQ': 'ETF', 'DIA': 'ETF', 'IWM': 'ETF',
        'VOO': 'ETF', 'IVV': 'ETF', 'VTI': 'ETF', 'VEA': 'ETF',
        'VWO': 'ETF', 'BND': 'ETF', 'GLD': 'ETF', 'SLV': 'ETF',
        '^GSPC': 'Index', '^DJI': 'Index', '^IXIC': 'Index', '^RUT': 'Index'
    }
    all_tickers.update(indices_etfs)
    
    # Clean up
    clean_tickers = {}
    for symbol, sector in all_tickers.items():
        if (symbol and isinstance(symbol, str) and symbol.strip() and 
            len(symbol) <= 8 and not symbol.startswith('.')):
            clean_tickers[symbol] = sector
    
    print(f"✔️ Total unique tickers: {len(clean_tickers)}")
    
    # Save to cache
    df_cache = pd.DataFrame(list(clean_tickers.items()), columns=["Symbol", "Sector"])
    df_cache.to_csv(TICKER_CACHE_FILE, index=False)
    print(f"💾 Ticker cache saved to {TICKER_CACHE_FILE}")
    
    return clean_tickers

def fetch_fmp_tickers():
    """Fetch tickers from Financial Modeling Prep with delay"""
    try:
        url = "https://financialmodelingprep.com/api/v3/stock/list?apikey=demo"
        response = fetch_with_retries(url)
        if response.status_code == 200:
            data = response.json()
            tickers = {}
            for item in data[:1000]:  # Limit to first 1000
                symbol = item.get('symbol', '').strip()
                sector = item.get('sector', 'Unknown').strip()
                exchange = item.get('exchange', '').strip()
                if symbol and exchange and ('NASDAQ' in exchange or 'NYSE' in exchange or 'AMEX' in exchange):
                    tickers[symbol] = sector
            print(f"✔️ Loaded {len(tickers)} tickers from FMP")
            return tickers
    except Exception as e:
        print(f"⚠️ FMP API failed: {e}")
    return {}

def fetch_wikipedia_index_components():
    """Fetch index components from Wikipedia with delays"""
    index_urls = {
        "S&P 500": "https://en.wikipedia.org/wiki/List_of_S%26P_500_companies",
        "Dow Jones": "https://en.wikipedia.org/wiki/Dow_Jones_Industrial_Average",
        "NASDAQ-100": "https://en.wikipedia.org/wiki/NASDAQ-100",
        "Russell 2000": "https://en.wikipedia.org/wiki/Russell_2000_Index"
    }
    
    tickers = {}
    for name, url in index_urls.items():
        try:
            print(f"📡 Fetching {name}...")
            response = fetch_with_retries(url)
            if response.status_code == 200:
                soup = BeautifulSoup(response.content, 'html.parser')
                tables = soup.find_all('table', {'class': 'wikitable'})
                if not tables:
                    tables = soup.find_all('table')
                
                for table in tables:
                    rows = table.find_all('tr')
                    for row in rows[1:]:
                        cells = row.find_all(['td', 'th'])
                        if len(cells) >= 2:
                            for i, cell in enumerate(cells):
                                text = cell.get_text().strip()
                                if (text and len(text) <= 5 and text.isalpha() and 
                                    not text.islower() and text.upper() == text):
                                    tickers[text] = f"Index - {name}"
                                    break
                
                print(f"✔️ Loaded {name} components")
                
        except Exception as e:
            print(f"⚠️ Wikipedia {name} failed: {e}")
    
    return tickers

# -----------------------
# OPTIONS SCANNING WITH CACHING
# -----------------------
def scan_options(ticker, sentiment, sector):
    """Scan for qualified options opportunities with caching"""
    if not ticker or ticker == 'None':
        return []

    try:
        # Use cached data for stock price
        df = fetch_yf_history_cached(ticker, period="2d")
        if df.empty or len(df) < 2:
            return []

        price, prev = df['Close'].iloc[-1], df['Close'].iloc[-2]
        if price < MIN_STOCK_PRICE or price > MAX_STOCK_PRICE:
            return []

        change = (price - prev) / prev * 100
        if not is_price_change_valid(sentiment, change):
            return []
            
        # Check momentum consistency
        if not is_rising_not_reversing(ticker, sentiment):
            return []

        # Get options chain with delay
        add_request_delay()
        stock = yf.Ticker(ticker)
        exp_dates = stock.options
        if not exp_dates:
            return []

        nearest_exp = exp_dates[0]
        
        # Use cached options data
        chain_data = fetch_yf_options_cached(ticker, nearest_exp)
        opts = chain_data['calls'] if sentiment == "Bullish" else chain_data['puts']
        
        if opts.empty:
            return []

        # Filter options with ENHANCED requirement: Volume to OI ratio >= 2:1
        valid_opts = opts[(opts['volume'] >= MIN_OPTION_VOLUME) & 
                         (opts['lastPrice'] >= MIN_OPTION_PRICE) &
                         (opts['openInterest'] > 0) &
                         (opts['volume'] >= 2 * opts['openInterest'])]  # ENHANCED: Volume >= 2 * OI
        
        if valid_opts.empty:
            return []

        results = []
        for _, r in valid_opts.iterrows():
            iv = r.get("impliedVolatility", 0)
            strike = r["strike"]
            last_price = r["lastPrice"]
            oi = r["openInterest"]
            vol = r["volume"]

            strike_distance = abs(strike - price)

            if (last_price < CHEAP_OPTION_THRESHOLD and
                STRIKE_DISTANCE_MIN <= strike_distance <= STRIKE_DISTANCE_MAX and
                iv > MIN_IV_THRESHOLD):
                
                # Calculate volume to OI ratio
                vol_oi_ratio = vol / oi if oi > 0 else 0
                
                results.append({
                    'ticker': ticker,
                    'type': "CALL" if sentiment == "Bullish" else "PUT",
                    'strike': strike,
                    'price': last_price,
                    'volume': int(vol),
                    'open_interest': int(oi),
                    'iv': round(iv, 2),
                    'expiry': nearest_exp,
                    'stock_price': round(price, 2),
                    'change_pct': round(change, 2),
                    'sector': sector,
                    'vol_oi_ratio': round(vol_oi_ratio, 2),
                    'sentiment': sentiment
                })
        
        return results
        
    except Exception as e:
        print(f"⚠️ Options scan error for {ticker}: {e}")
        return []

# -----------------------
# RISK MANAGEMENT & POSITION SIZING
# -----------------------
def calculate_option_position_size(account_value, option_price):
    """Calculate number of option contracts to buy"""
    max_risk_amount = account_value * RISK_PER_TRADE
    
    if option_price <= 0:
        return 0
    
    contracts = int(max_risk_amount / option_price)
    contracts = min(contracts, MAX_CONTRACTS_PER_TRADE)
    
    return max(1, contracts)  # At least 1 contract

def calculate_option_targets(option_price, option_type):
    """Calculate profit target and stop loss for options"""
    # Conservative targets for options
    if option_price < 0.50:
        target_price = round(option_price * 1.8, 2)  # 80% profit target
        stop_price = round(option_price * 0.6, 2)    # 40% stop loss
    else:
        target_price = round(option_price * 1.5, 2)  # 50% profit target
        stop_price = round(option_price * 0.7, 2)    # 30% stop loss
    
    return target_price, stop_price

# -----------------------
# IBKR INTEGRATION WITH DELAYS
# -----------------------
def connect_ib(max_attempts=4):
    """Connect to IBKR TWS/Gateway with delays"""
    delay = 1
    attempts = 0
    while attempts < max_attempts:
        attempts += 1
        try:
            if ib.isConnected():
                return True
            
            print(f"🔗 Connecting to IB (attempt {attempts}/{max_attempts})...")
            time.sleep(random.uniform(0.5, 1.0))  # Add delay before connection
            
            ib.connect(IB_HOST, IB_PORT, clientId=IB_CLIENT_ID)
            
            if ib.isConnected():
                try:
                    ib.reqMarketDataType(1)  # Live data
                except Exception:
                    pass
                print("✅ Connected to IB for options trading.")
                return True
                
        except Exception as e:
            print(f"⚠️ IB connect attempt {attempts} failed: {e}")
            if attempts < max_attempts:
                time.sleep(delay)
                delay = min(delay * 2, 30)
    
    return ib.isConnected()

def create_option_contract(ticker, strike, right, expiry):
    """Create IBKR option contract with delay"""
    # Parse expiry date (YYYY-MM-DD to YYYYMMDD)
    if isinstance(expiry, str):
        expiry_date = expiry.replace('-', '')
    else:
        expiry_date = expiry.strftime('%Y%m%d')
    
    # Add small delay before contract creation
    time.sleep(random.uniform(0.1, 0.3))
    
    contract = Option(ticker, 'SMART', 'USD', strike, right, expiry_date)
    try:
        ib.qualifyContracts(contract)
        return contract
    except Exception as e:
        print(f"❌ Contract qualification failed for {ticker}: {e}")
        return None

def place_option_trade(option_signal, account_value):
    """Place option trade with IBKR - with delays"""
    global daily_order_count
    
    if daily_order_count >= MAX_DAILY_ORDERS:
        print("❌ Daily order cap reached; skipping.")
        return False
    
    ticker = option_signal['ticker']
    option_type = option_signal['type']
    strike = option_signal['strike']
    expiry = option_signal['expiry']
    option_price = option_signal['price']
    
    # Calculate position size
    contracts = calculate_option_position_size(account_value, option_price)
    
    if contracts <= 0:
        print(f"❌ Zero contracts for {ticker}; skipping.")
        return False
    
    # Create option contract
    right = 'C' if option_type == "CALL" else 'P'
    
    # Ensure correct expiry date format for IBKR
    try:
        expiry_date_obj = datetime.strptime(expiry, '%Y-%m-%d')
        expiry_formatted = expiry_date_obj.strftime('%Y%m%d')
    except Exception as e:
        print(f"❌ Failed to parse expiry date '{expiry}' for {ticker}: {e}")
        return False
    
    contract = create_option_contract(ticker, strike, right, expiry_formatted)
    
    if not contract:
        return False
    
    # Get current option price from IBKR with delay
    try:
        # Add delay before market data request
        time.sleep(random.uniform(0.2, 0.5))
        
        tick = ib.reqMktData(contract, '', False, False)
        time.sleep(1)  # Wait for data
        
        current_price = getattr(tick, 'last', None) or getattr(tick, 'close', None) or option_price
        bid = getattr(tick, 'bid', current_price)
        ask = getattr(tick, 'ask', current_price)
        
        # CRITICAL: Validate price before proceeding
        if current_price is None or (isinstance(current_price, float) and math.isnan(current_price)):
            print(f"❌ ABORTING TRADE: Could not retrieve valid market price for {ticker}. Contract may be invalid or halted.")
            try:
                ib.cancelMktData(tick)
            except Exception:
                pass
            return False
        
        # Use ask price for BUY orders
        limit_price = round(ask if ask else current_price, 2)
        
        try:
            ib.cancelMktData(tick)
        except Exception:
            pass
    except Exception as e:
        print(f"⚠️ Price check failed for {ticker}, using scanned price: {e}")
        limit_price = option_price
    
    # Calculate targets
    target_price, stop_price = calculate_option_targets(limit_price, option_type)
    
    # Place BUY order with delay
    order = LimitOrder('BUY', contracts, limit_price)
    
    try:
        # Add delay before placing order
        time.sleep(random.uniform(0.5, 1.0))
        
        trade = ib.placeOrder(contract, order)
        print(f"📈 Placed {option_type} order: {ticker} {strike} {option_type} "
              f"@{limit_price} x{contracts} contracts")
        
        # Wait for order execution
        time.sleep(2)
        
        # Check if order was filled
        filled = False
        entry_price_actual = limit_price
        
        if hasattr(trade, 'orderStatus') and trade.orderStatus.status == 'Filled':
            filled = True
            if hasattr(trade.orderStatus, 'avgFillPrice'):
                entry_price_actual = trade.orderStatus.avgFillPrice
                print(f"✅ Order filled @ {entry_price_actual}")
        
        if filled:
            daily_order_count += 1
            
            # Log the trade
            note = (f"IV:{option_signal['iv']} Vol:{option_signal['volume']} "
                   f"OI:{option_signal['open_interest']} Vol/OI:{option_signal['vol_oi_ratio']}")
            
            log_row([
                datetime.now().isoformat(),
                'OPTION_BUY',
                ticker,
                option_type,
                strike,
                expiry,
                contracts,
                entry_price_actual,
                stop_price,
                target_price,
                note
            ])
            
            print(f"✅ Option trade executed: {ticker} {option_type} {strike} "
                  f"| Entry: ${entry_price_actual} | Target: ${target_price} | Stop: ${stop_price}")
            
            # SEND TELEGRAM NOTIFICATION
            trade_data = {
                'ticker': ticker,
                'sentiment': option_signal['sentiment'],
                'option_type': option_type,
                'strike': strike,
                'entry_price': entry_price_actual,
                'volume': option_signal['volume'],
                'open_interest': option_signal['open_interest'],
                'iv': option_signal['iv'],
                'contracts': contracts,
                'stock_price': option_signal['stock_price'],
                'target_price': target_price,
                'stop_price': stop_price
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
# PROGRESS TRACKING
# -----------------------
class ProgressTracker:
    def __init__(self, total):
        self.total = total
        self.scanned = 0
        self.found = 0
        self.start_time = time.time()
    
    def update(self, found_count=0):
        self.scanned += 1
        self.found += found_count
        if self.scanned % 50 == 0:
            elapsed = time.time() - self.start_time
            rate = self.scanned / elapsed if elapsed > 0 else 0
            print(f"[{self.scanned}/{self.total}] Found {self.found} opportunities "
                  f"({rate:.1f} tickers/sec)")

# -----------------------
# MAIN TRADING LOOP WITH CACHE MANAGEMENT
# -----------------------
def main_loop(test_once=False):
    """Main options trading loop with cache and delay management"""
    global daily_order_count
    
    print("🤖 KOTEGAWA OPTIONS BOT 4 - Starting with Caching")
    print("="*60)
    print(f"Request Delays: {MIN_REQUEST_DELAY}-{MAX_REQUEST_DELAY} seconds")
    print(f"Cache TTL: {CACHE_TTL_SECONDS} seconds")
    print(f"Sentiment Cache TTL: {SENTIMENT_CACHE_TTL} seconds")
    
    # Connect to IBKR
    if not connect_ib():
        print("❌ Failed to connect to IBKR")
        return
    
    # Get market sentiment
    market_sentiment = get_market_sentiment()
    
    if market_sentiment == "Neutral":
        print("⚠️ Market is neutral, waiting for clear direction...")
        if not test_once:
            time.sleep(REFRESH_MINUTES * 60)
        return
    
    # Get ticker universe
    tickers = fetch_all_us_tickers()
    total_tickers = len(tickers)
    
    print(f"🔍 Scanning {total_tickers} tickers for {market_sentiment} options opportunities...")
    print(f"📊 Filters: Price <${CHEAP_OPTION_THRESHOLD}, IV>{MIN_IV_THRESHOLD}, Vol>{MIN_OPTION_VOLUME}")
    print(f"📈 ENHANCED: Volume to OI ratio >= 2:1")
    print(f"💾 Cache Stats: {len(_data_cache)} items, {len(_yf_cache)} YF items")
    
    account_value = 100000  # Starting account value
    consecutive_losses = 0
    
    try:
        while True:
            start_time = datetime.now()
            print(f"\n🔄 Options Scan at {start_time.strftime('%Y-%m-%d %H:%M:%S')}")
            
            # Clear expired cache entries
            clear_expired_cache()
            
            signals_found = 0
            trades_placed = 0
            results = []
            
            # Scan for options using ThreadPoolExecutor
            tracker = ProgressTracker(total_tickers)
            
            with ThreadPoolExecutor(max_workers=THREADS) as ex:
                futures = {ex.submit(scan_options, symbol, market_sentiment, sector): symbol 
                          for symbol, sector in tickers.items()}
                
                for future in as_completed(futures):
                    symbol = futures[future]
                    try:
                        option_signals = future.result()
                        if option_signals:
                            results.extend(option_signals)
                            signals_found += len(option_signals)
                            tracker.update(len(option_signals))
                            if len(option_signals) > 0:
                                print(f"✅ Found {len(option_signals)} in {symbol}")
                        else:
                            tracker.update()
                    except Exception as e:
                        tracker.update()
                        print(f"⚠️ Error with {symbol}: {e}")
            
            # Sort and filter results
            if results:
                df = pd.DataFrame(results)
                df = df.sort_values(["volume", "iv"], ascending=[False, False])
                
                print(f"\n💎 Found {len(results)} total opportunities:")
                print(df[['ticker', 'type', 'strike', 'price', 'volume', 'open_interest', 
                         'vol_oi_ratio', 'iv', 'stock_price', 'change_pct']].head(10))
                
                # Trade the top opportunities
                for _, signal in df.head(3).iterrows():  # Trade top 3
                    if place_option_trade(signal, account_value):
                        trades_placed += 1
                        
                        # Simple win/loss tracking
                        if random.random() < 0.6:  # Assume 60% win rate
                            consecutive_losses = 0
                        else:
                            consecutive_losses += 1
                        
                        # Small delay between trades
                        time.sleep(random.uniform(2, 3))
                
            else:
                print("🚫 No qualified options opportunities found")
            
            # Summary
            duration = (datetime.now() - start_time).total_seconds()
            print(f"\n📊 Scan Summary:")
            print(f"   Signals Found: {signals_found}")
            print(f"   Trades Placed: {trades_placed}")
            print(f"   Daily Orders: {daily_order_count}/{MAX_DAILY_ORDERS}")
            print(f"   Cache Size: {len(_data_cache)} items")
            print(f"   YF Cache Size: {len(_yf_cache)} items")
            print(f"   Scan Duration: {duration:.1f}s")
            
            if test_once:
                print("🧪 Test mode - exiting after one scan")
                break
                
            print(f"\n💤 Sleeping {REFRESH_MINUTES} minutes until next scan...")
            time.sleep(REFRESH_MINUTES * 60)
            
    except KeyboardInterrupt:
        print("\n🛑 Stopped by user")
    except Exception as e:
        print(f"❌ Fatal error in main loop: {e}")
        traceback.print_exc()
    finally:
        try:
            # Save sentiment cache on exit
            save_sentiment_cache(SENTIMENT_CACHE)
            print("💾 Sentiment cache saved")
            
            ib.disconnect()
            print("🔌 Disconnected from IB")
        except Exception:
            pass

# -----------------------
# ENTRY POINT
# -----------------------
if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description="Kotegawa Options Trading Bot + IBKR")
    parser.add_argument('--test-now', action='store_true', help='Run one scan immediately and exit (test mode)')
    parser.add_argument('--clear-cache', action='store_true', help='Clear all cached data before starting')
    args = parser.parse_args()

    print("🤖 KOTEGAWA OPTIONS BOT 4 - Cheap Options Strategy with Caching")
    print("="*60)
    print(f"FIXES APPLIED: 1. Fixed expiry format 2. Added price validation")
    print(f"Strategy: Scan for cheap options (<${CHEAP_OPTION_THRESHOLD}) with high volume")
    print(f"Filters: IV > {MIN_IV_THRESHOLD}, Volume > {MIN_OPTION_VOLUME}")
    print(f"ENHANCED: Volume to OI ratio >= 2:1")
    print(f"Request Delays: {MIN_REQUEST_DELAY}-{MAX_REQUEST_DELAY} seconds")
    print(f"Cache TTL: {CACHE_TTL_SECONDS} seconds")
    print(f"Risk: {RISK_PER_TRADE*100}% per trade, Max {MAX_CONTRACTS_PER_TRADE} contracts")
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
    initial_delay = random.uniform(2, 3)
    print(f"⏳ Starting with initial delay of {initial_delay:.1f} seconds...")
    time.sleep(initial_delay)

    if args.test_now:
        main_loop(test_once=True)
    else:
        main_loop(test_once=False)
