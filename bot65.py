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

ENHANCED: Added comprehensive rate limiting protection for Yahoo Finance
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
warnings.filterwarnings('ignore')

# ========== ENHANCED CONFIGURATION ========== #
CHEAP_OPTION_THRESHOLD = 0.60
STRIKE_DISTANCE_MIN = 0.30
STRIKE_DISTANCE_MAX = 0.90
MIN_IV_THRESHOLD = 0.35
THREADS = 12 #15  # Optimized for performance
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

# Yahoo Finance Rate Limiting Config - ENHANCED FOR BOT 5
YF_RETRY_ATTEMPTS = 4           # Max retry attempts for each yfinance call
YF_BASE_DELAY = 3              # Base delay between retries in seconds
YF_MAX_DELAY = 45              # Maximum delay between retries
YF_BATCH_SIZE = 100             # Process N tickers then pause (adjusted for 15 threads)
YF_BATCH_DELAY = 8             # Delay between batches in seconds
YF_INDIVIDUAL_DELAY = 1.0      # Small delay between individual ticker processing
YF_SENTIMENT_DELAY = 2.0       # Additional delay for sentiment analysis (heavier API calls)

# IBKR Config
IB_HOST = "127.0.0.1"
IB_PORT = 4002
IB_CLIENT_ID = 21  # Unique client ID for Bot 5

# Telegram Notification Config - ADDED FOR BOT 5
TELEGRAM_BOT_TOKEN = "8202302370:AAFwTjxvaXaSzbm1JROcWIjrExFgyY9u0fE"
TELEGRAM_CHAT_ID = "1940086684"
TELEGRAM_API_URL = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"

# Enhanced Caching
TICKER_CACHE_FILE = "bot5_tickers_cache.csv"
SENTIMENT_CACHE_FILE = "bot5_sentiment_cache.json"
SENTIMENT_CACHE_DURATION = 3600  # 1 hour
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
last_yf_request_time = {}  # Track last yfinance request time per ticker for rate limiting

# -----------------------
# ENHANCED YAHOO FINANCE RATE LIMITING FUNCTIONS
# -----------------------
def yfinance_call_with_retry(func, ticker, *args, **kwargs):
    """
    Universal wrapper for yfinance calls with exponential backoff retry logic
    and comprehensive rate limiting protection
    """
    global last_yf_request_time
    
    # Apply throttling: Ensure minimum time between yfinance requests for same ticker
    current_time = time.time()
    if ticker in last_yf_request_time:
        time_since_last = current_time - last_yf_request_time[ticker]
        # Use longer delays for heavier operations (sentiment vs data fetch)
        min_delay = YF_SENTIMENT_DELAY if func.__name__ == 'get_sentiment_original' else YF_INDIVIDUAL_DELAY
        if time_since_last < min_delay:
            sleep_time = min_delay - time_since_last
            time.sleep(sleep_time)
    
    last_yf_request_time[ticker] = time.time()
    
    for attempt in range(YF_RETRY_ATTEMPTS):
        try:
            result = func(ticker, *args, **kwargs)
            
            # For sentiment function, check if we got a valid result
            if func.__name__ == 'get_sentiment_original':
                if result in ["Unknown", None]:
                    # Only retry if we have attempts left
                    if attempt < YF_RETRY_ATTEMPTS - 1:
                        wait_time = min(YF_BASE_DELAY * (2 ** attempt), YF_MAX_DELAY)
                        wait_time += random.uniform(0, 2)  # Add jitter
                        print(f"{ticker}: Sentiment failed (attempt {attempt+1}/{YF_RETRY_ATTEMPTS}). Waiting {wait_time:.1f}s...")
                        time.sleep(wait_time)
                        continue
                return result
            
            # For data fetching functions, check if we got empty data
            elif isinstance(result, pd.DataFrame) and result.empty:
                if attempt < YF_RETRY_ATTEMPTS - 1:
                    wait_time = min(YF_BASE_DELAY * (2 ** attempt), YF_MAX_DELAY)
                    wait_time += random.uniform(0, 1.5)  # Add jitter
                    print(f"{ticker}: Empty response (attempt {attempt+1}/{YF_RETRY_ATTEMPTS}). Waiting {wait_time:.1f}s...")
                    time.sleep(wait_time)
                    continue
                else:
                    print(f"{ticker}: Empty response after {YF_RETRY_ATTEMPTS} attempts")
                    return result
            
            return result
            
        except Exception as e:
            error_msg = str(e).lower()
            
            # Check for rate limiting or connection issues
            is_rate_limit = any(term in error_msg for term in [
                'too many requests', 
                'rate limit', 
                '429', 
                'timeout', 
                'connection',
                'remote end closed',
                'forbidden',
                'service unavailable'
            ])
            
            if is_rate_limit and attempt < YF_RETRY_ATTEMPTS - 1:
                # Exponential backoff with jitter
                wait_time = min(YF_BASE_DELAY * (2 ** attempt), YF_MAX_DELAY)
                wait_time += random.uniform(0, 3)  # Add random jitter
                print(f"{ticker}: Rate limited (attempt {attempt+1}/{YF_RETRY_ATTEMPTS}). Waiting {wait_time:.1f}s...")
                time.sleep(wait_time)
                continue
            else:
                # For other errors or final attempt
                if "no data found" in error_msg or "symbol may be delisted" in error_msg:
                    if func.__name__ != 'get_sentiment_original':
                        print(f"{ticker}: Possibly delisted; no price data found")
                elif "404" in error_msg:
                    if func.__name__ != 'get_sentiment_original':
                        print(f"{ticker}: Possibly delisted; no price data found (404)")
                else:
                    if func.__name__ != 'get_sentiment_original':
                        print(f"{ticker}: Error: {e}")
                
                # Return appropriate default based on function
                if func.__name__ == 'get_sentiment_original':
                    return "Unknown"
                elif func.__name__ in ['scan_options_original', 'is_rising_not_reversing_original']:
                    return [] if func.__name__ == 'scan_options_original' else False
                else:
                    return pd.DataFrame()
    
    # If all retries failed, return appropriate default
    if func.__name__ == 'get_sentiment_original':
        return "Unknown"
    elif func.__name__ in ['scan_options_original', 'is_rising_not_reversing_original']:
        return [] if func.__name__ == 'scan_options_original' else False
    else:
        return pd.DataFrame()

# -----------------------
# TELEGRAM NOTIFICATION FUNCTION - ADDED FOR BOT 5
# -----------------------
def send_telegram_notification(trade_data):
    """
    Send instant Telegram notification for trade execution in Bot 5
    Format: TICKER  SENTIMENT  TYPE    STRIKE  PRICE  VOLUME  OI  IV        STOCK_PRICE  TARGET
    """
    try:
        # Format the trade data according to your specified format
        compact_message = (
            f"{trade_data['ticker']}  {trade_data['sentiment']}  {trade_data['option_type']}    "
            f"{trade_data['strike']}   {trade_data['entry_price']}   {trade_data['volume']}  "
            f"{trade_data['open_interest']}  {trade_data['iv']}         {trade_data['stock_price']}     "
            f"{trade_data['target_price']}"
        )
        
        # Enhanced message with Bot 5 identifier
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
                    if current_time - v.get('timestamp', 0) < SENTIMENT_CACHE_DURATION:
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
# ENHANCED UTILITIES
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
    """Enhanced fetch with better error handling"""
    for attempt in range(max_retries):
        try:
            response = session.get(url, timeout=timeout)
            response.raise_for_status()
            return response
        except Exception as e:
            print(f"⚠️ Retry {attempt + 1}/{max_retries} failed for {url}: {e}")
            if attempt < max_retries - 1:
                time.sleep(2 ** attempt)  # Exponential backoff
    raise Exception(f"❌ Failed after {max_retries} retries: {url}")

# -----------------------
# ENHANCED TICKER UNIVERSE
# -----------------------
def load_index_components():
    """Enhanced index component loading with multiple sources"""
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
                
            time.sleep(1)  # Rate limiting
            
        except Exception as e:
            print(f"⚠️ Failed to load {name}: {e}")
    
    return tickers

def fetch_all_us_tickers():
    """Enhanced ticker fetching with better caching"""
    # Check cache validity
    if os.path.exists(TICKER_CACHE_FILE):
        cache_time = datetime.fromtimestamp(os.path.getmtime(TICKER_CACHE_FILE))
        if (datetime.now() - cache_time).days < 1:  # Refresh daily
            print(f"🗂 Using cached tickers from {TICKER_CACHE_FILE}")
            try:
                df_cache = pd.read_csv(TICKER_CACHE_FILE)
                if 'Symbol' in df_cache.columns and 'Sector' in df_cache.columns:
                    return dict(zip(df_cache['Symbol'], df_cache['Sector']))
            except Exception as e:
                print(f"⚠️ Cache load failed: {e}")

    print("🔄 Fetching fresh ticker data...")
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
# ENHANCED SENTIMENT ANALYSIS (WITH RATE LIMITING)
# -----------------------
def get_sentiment_original(ticker):
    """Original sentiment analysis logic - kept intact"""
    # Check cache first
    cached = SENTIMENT_CACHE.get(ticker)
    if cached and (time.time() - cached.get('timestamp', 0) < SENTIMENT_CACHE_DURATION):
        return cached['sentiment']
    
    for attempt in range(MAX_RETRIES):
        try:
            time.sleep(1.5)  # Conservative rate limiting
            
            stock = yf.Ticker(ticker)
            df = stock.history(period="21d")
            
            if len(df) < 20:
                print(f"⚠️ Insufficient data for {ticker}")
                sentiment = "Unknown"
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

def get_sentiment(ticker):
    """Enhanced sentiment analysis with rate limiting wrapper"""
    return yfinance_call_with_retry(get_sentiment_original, ticker)

def get_market_sentiment():
    """Enhanced market sentiment with multiple indicators"""
    print("📊 Analyzing comprehensive market sentiment...")
    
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
        time.sleep(1)  # Rate limiting
    
    # Determine overall market sentiment
    bullish_count = sum(1 for s in sentiments.values() if s == "Bullish")
    bearish_count = sum(1 for s in sentiments.values() if s == "Bearish")
    total_indicators = len(indicators)
    
    if bullish_count >= total_indicators - 1:  # 3 out of 4 or 4 out of 4
        market_sentiment = "Bullish"
    elif bearish_count >= total_indicators - 1:
        market_sentiment = "Bearish" 
    else:
        market_sentiment = "Neutral"
    
    print(f"🎯 Overall Market Sentiment: {market_sentiment}")
    print(f"   (Bullish: {bullish_count}/{total_indicators}, Bearish: {bearish_count}/{total_indicators})")
    
    return market_sentiment

# -----------------------
# ENHANCED MOMENTUM & REVERSAL DETECTION (WITH RATE LIMITING)
# -----------------------
def is_price_change_valid(sentiment, change):
    """Enhanced price change validation"""
    if sentiment == "Bullish":
        return 1.5 <= change <= 4.5  # Slightly wider range
    elif sentiment == "Bearish":
        return -5.5 <= change <= -1.5  # Slightly wider range
    return False

def is_rising_not_reversing_original(ticker, sentiment):
    """Original momentum detection logic - kept intact"""
    try:
        stock_data = yf.Ticker(ticker).history(period="6d")  # Extra day for better analysis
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

def is_rising_not_reversing(ticker, sentiment):
    """Enhanced momentum detection with rate limiting wrapper"""
    return yfinance_call_with_retry(is_rising_not_reversing_original, ticker, sentiment)

# -----------------------
# ENHANCED OPTIONS SCANNING (WITH RATE LIMITING)
# -----------------------
def scan_options_original(ticker, sentiment, sector):
    """Original options scanning logic - kept intact"""
    if not ticker:
        return []

    try:
        stock = yf.Ticker(ticker)
        hist = stock.history(period="2d")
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

        expiries = stock.options
        if not expiries:
            return []

        nearest_exp = expiries[0]
        chain = stock.option_chain(nearest_exp)
        opts = chain.calls if sentiment == "Bullish" else chain.puts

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
        return []

def scan_options(ticker, sentiment, sector):
    """Enhanced options scanning with rate limiting wrapper"""
    return yfinance_call_with_retry(scan_options_original, ticker, sentiment, sector)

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
# ENHANCED IBKR INTEGRATION
# -----------------------
def connect_ib(max_attempts=5):
    """Enhanced IB connection with better error handling"""
    delay = 2
    attempts = 0
    while attempts < max_attempts:
        attempts += 1
        try:
            if ib.isConnected():
                print("✅ Already connected to IB")
                return True
                
            print(f"🔗 Connecting to IB (attempt {attempts}/{max_attempts})...")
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
    """Enhanced contract creation with validation"""
    try:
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
    """Enhanced option trading with better execution and Telegram notifications"""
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
    
    # Create contract
    right = 'C' if option_type == "CALL" else 'P'
    contract = create_option_contract(ticker, strike, right, expiry)
    
    if not contract:
        return False
    
    # Get real-time pricing
    try:
        print(f"📊 Getting real-time quote for {ticker}...")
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
    
    # Place order
    order = LimitOrder('BUY', contracts, limit_price)
    
    try:
        print(f"📈 Placing {option_type} order: {ticker} {strike} {option_type} "
              f"@ ${limit_price} x {contracts} contracts")
        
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
            
            # SEND TELEGRAM NOTIFICATION - ADDED FOR BOT 5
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
# ENHANCED MAIN TRADING LOOP WITH BATCH PROCESSING
# -----------------------
def main_loop(test_once=False):
    """Enhanced main trading loop with rate limiting protection"""
    global daily_order_count
    
    print("🤖 KOTEGAWA OPTIONS BOT 5 - Enhanced Edition")
    print("="*60)
    print(f"⚠️ Rate Limiting Protection: Enabled")
    print(f"   Retry attempts: {YF_RETRY_ATTEMPTS}")
    print(f"   Batch size: {YF_BATCH_SIZE} tickers")
    print(f"   Batch delay: {YF_BATCH_DELAY}s")
    print(f"   Individual delay: {YF_INDIVIDUAL_DELAY}s")
    print("="*60)
    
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
            print(f"🔄 Rate Limit Protection: Batches of {YF_BATCH_SIZE} with {YF_BATCH_DELAY}s delays")
            
            signals_found = 0
            trades_placed = 0
            results = []
            
            # Enhanced scanning with batch processing for rate limiting
            tracker = EnhancedProgressTracker(total_tickers)
            
            # Convert tickers dict to list of tuples for batch processing
            ticker_items = list(tickers.items())
            
            # Process tickers in batches
            for batch_start in range(0, len(ticker_items), YF_BATCH_SIZE):
                batch_end = min(batch_start + YF_BATCH_SIZE, len(ticker_items))
                current_batch = ticker_items[batch_start:batch_end]
                
                print(f"\n📦 Processing batch {batch_start//YF_BATCH_SIZE + 1}/{(len(ticker_items) + YF_BATCH_SIZE - 1)//YF_BATCH_SIZE}: {len(current_batch)} tickers")
                batch_start_time = time.time()
                
                with ThreadPoolExecutor(max_workers=min(THREADS, len(current_batch))) as executor:
                    futures = {
                        executor.submit(scan_options, symbol, market_sentiment, sector): symbol 
                        for symbol, sector in current_batch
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
                
                batch_duration = time.time() - batch_start_time
                print(f"✅ Batch completed in {batch_duration:.1f}s, found {len(results)-signals_found} signals")
                
                # Add delay between batches (unless this is the last batch)
                if batch_end < len(ticker_items):
                    print(f"⏳ Waiting {YF_BATCH_DELAY}s before next batch to avoid rate limits...")
                    time.sleep(YF_BATCH_DELAY)
            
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
                        time.sleep(2)
                
            else:
                print("🚫 No qualified options opportunities found")
            
            # Enhanced summary
            duration = (datetime.now() - start_time).total_seconds()
            print(f"\n📊 ENHANCED SCAN SUMMARY:")
            print(f"   Signals Found: {signals_found}")
            print(f"   Trades Placed: {trades_placed}")
            print(f"   Daily Orders: {daily_order_count}/{MAX_DAILY_ORDERS}")
            print(f"   Consecutive Losses: {consecutive_losses}")
            print(f"   Scan Duration: {duration:.1f}s")
            print(f"   Rate Limit Status: ✅ Protected")
            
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
        except Exception:
            pass

# -----------------------
# ENTRY POINT
# -----------------------
if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description="Kotegawa Options Bot 5 - Enhanced")
    parser.add_argument('--test-now', action='store_true', help='Run one scan and exit (test mode)')
    parser.add_argument('--no-throttle', action='store_true', help='Disable rate limiting throttling (for testing)')
    args = parser.parse_args()

    # Optionally disable throttling for testing
    if args.no_throttle:
        print("⚠️ WARNING: Rate limiting protection disabled for testing!")
        YF_BATCH_SIZE = 1000  # Process all at once
        YF_BATCH_DELAY = 0
        YF_INDIVIDUAL_DELAY = 0
        YF_SENTIMENT_DELAY = 0

    print("🤖 UNSUAL WHALES MOMENTUM OPTIONS BOT 5 - Enhanced Edition")
    print(f"Strategy: Enhanced cheap options scanning with caching")
    print(f"Filters: Price <${CHEAP_OPTION_THRESHOLD}, IV>{MIN_IV_THRESHOLD}, Vol>{MIN_OPTION_VOLUME}")
    print(f"Risk: {RISK_PER_TRADE*100}% per trade, Max {MAX_CONTRACTS_PER_TRADE} contracts")
    print(f"Cache: Ticker & sentiment caching enabled")
    print(f"Telegram: Instant notifications enabled for Bot 5")
    print(f"Rate Limiting: ✅ Comprehensive protection enabled")
    print("="*60)

    if args.test_now:
        main_loop(test_once=True)
    else:
        main_loop(test_once=False)
