#!/usr/bin/env python3
"""
intraday_pattern_ibkr.py

Intraday scanner (Pattern 1, Pattern 2 & Pattern 3) integrated with IBKR (paper)
- Pattern1: First Red Day Bounce Short (short from open)
- Pattern2: Pre-market Breakout + Panic Dip (wait for dip/red then short)
- Pattern3: Momentum Reversal Long (two down days then reversal with volume)
Safety: Limit entries, shortable check, automatic trading, logging.

ENHANCED: Added robust rate limiting protection for Yahoo Finance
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
import re
import asyncio
from io import StringIO
from datetime import datetime, timedelta
from concurrent.futures import ThreadPoolExecutor, as_completed
from ib_insync import IB, Stock, LimitOrder, StopOrder, MarketOrder

# -----------------------
# CONFIG (adjust as needed)
# -----------------------
PREMARKET_GAP_THRESHOLD = 0.10   # 10%
PREMARKET_VOL_THRESHOLD = 100_000  # 100k shares
RUNUP_MIN = 0.3                  # 30% min run-up for Pattern 1
RUNUP_MAX = 1.0                  # 100% max run-up for Pattern 1
VOLUME_REL_THRESHOLD = 1.5       # Volume relative to 10-day avg
MOMENTUM_VOLUME_THRESHOLD = 1.1  # 10% above average volume for Pattern 3
MIN_HOLDING_DAYS = 1

REFRESH_MINUTES = 14 #5
THREADS = 8 #8
MAX_SHARES_PER_ORDER = 200
MAX_DAILY_ORDERS = 30
CASH_PER_TRADE = 2000
LIMIT_OFFSET = 0.03   # absolute $ offset for limit orders (adjust to percent if desired)
LOG_FILE = "intraday_trade_log.csv"

# Yahoo Finance Rate Limiting Config
YF_RETRY_ATTEMPTS = 3           # Max retry attempts for each ticker
YF_BASE_DELAY = 2              # Base delay between retries in seconds
YF_MAX_DELAY = 30              # Maximum delay between retries
YF_BATCH_SIZE = 5             # Process N tickers then pause
YF_BATCH_DELAY = 5             # Delay between batches in seconds
YF_INDIVIDUAL_DELAY = 0.5       # Small delay between individual ticker processing

# IBKR config
IB_HOST = "127.0.0.1"
IB_PORT = 4002   # paper TWS default
IB_CLIENT_ID = 476

# -----------------------
# GLOBALS
# -----------------------
session = requests.Session()
session.headers.update({"User-Agent": "Mozilla/5.0"})
ib = IB()
daily_order_count = 0
active_symbols = set()  # Track symbols with active orders to prevent duplicates
last_request_time = {}  # Track last request time per ticker for rate limiting

# -----------------------
# UTILITIES
# -----------------------
def log_row(row):
    header = ['timestamp','action','symbol','qty','entry_price','take_price','stop_price','note']
    if not os.path.exists(LOG_FILE):
        with open(LOG_FILE, 'w', newline='') as f:
            f.write(",".join(header) + "\n")
    with open(LOG_FILE, 'a', newline='') as f:
        f.write(",".join([str(x) for x in row]) + "\n")

def limit_price_offset(side, reference_price, offset=LIMIT_OFFSET):
    if reference_price is None or reference_price == 0:
        return None
    if side == 'SELL':
        return round(max(0.01, reference_price - offset), 2)
    else:
        return round(reference_price + offset, 2)

# -----------------------
# ENHANCED YAHOO FINANCE FETCH FUNCTIONS
# -----------------------
def fetch_with_retry_and_throttle(func, ticker, *args, **kwargs):
    """
    Universal wrapper for Yahoo Finance calls with exponential backoff retry logic
    and request throttling to avoid rate limits
    """
    global last_request_time
    
    # Apply throttling: Ensure minimum time between requests for same ticker
    current_time = time.time()
    if ticker in last_request_time:
        time_since_last = current_time - last_request_time[ticker]
        if time_since_last < YF_INDIVIDUAL_DELAY:
            sleep_time = YF_INDIVIDUAL_DELAY - time_since_last
            time.sleep(sleep_time)
    
    last_request_time[ticker] = time.time()
    
    for attempt in range(YF_RETRY_ATTEMPTS):
        try:
            result = func(ticker, *args, **kwargs)
            
            # Check if we got an empty dataframe (might indicate rate limiting)
            if isinstance(result, pd.DataFrame) and result.empty:
                # Only retry if we have attempts left and it might be rate limiting
                if attempt < YF_RETRY_ATTEMPTS - 1:
                    wait_time = min(YF_BASE_DELAY * (2 ** attempt), YF_MAX_DELAY)
                    wait_time += random.uniform(0, 1)  # Add jitter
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
                'remote end closed'
            ])
            
            if is_rate_limit and attempt < YF_RETRY_ATTEMPTS - 1:
                # Exponential backoff with jitter
                wait_time = min(YF_BASE_DELAY * (2 ** attempt), YF_MAX_DELAY)
                wait_time += random.uniform(0, 2)  # Add random jitter
                print(f"{ticker}: Rate limited (attempt {attempt+1}/{YF_RETRY_ATTEMPTS}). Waiting {wait_time:.1f}s...")
                time.sleep(wait_time)
                continue
            else:
                # For other errors or final attempt
                if "no data found" in error_msg or "symbol may be delisted" in error_msg:
                    print(f"{ticker}: Possibly delisted; no price data found")
                elif "404" in error_msg:
                    print(f"{ticker}: Possibly delisted; no price data found (404)")
                else:
                    print(f"{ticker}: Error: {e}")
                # Return empty dataframe to match original behavior
                if func.__name__ in ['fetch_daily_original', 'fetch_intraday_original']:
                    return pd.DataFrame()
                else:
                    raise
    
    # If all retries failed, return empty dataframe
    if func.__name__ in ['fetch_daily_original', 'fetch_intraday_original']:
        return pd.DataFrame()
    else:
        return None

# Original fetch functions (renamed)
def fetch_intraday_original(ticker, period="1d", interval="5m"):
    try:
        df = yf.Ticker(ticker).history(period=period, interval=interval, prepost=True)
        if df.empty:
            print(f"{ticker}: No intraday data available")
        return df
    except Exception as e:
        print(f"{ticker}: Intraday fetch error: {e}")
        return pd.DataFrame()

def fetch_daily_original(ticker, period="15d"):
    try:
        df = yf.Ticker(ticker).history(period=period)
        if df.empty:
            print(f"{ticker}: possibly delisted; no price data found  (period={period})")
        return df
    except Exception as e:
        # Check if it's a specific Yahoo error
        if "No data found" in str(e) or "symbol may be delisted" in str(e):
            print(f"{ticker}: possibly delisted; no price data found  (period={period}) (Yahoo error = '{e}')")
        elif "404" in str(e):
            print(f"{ticker}: possibly delisted; no price data found  (period={period}) (Yahoo error = '{e}')")
        else:
            print(f"{ticker}: Daily fetch error: {e}")
        return pd.DataFrame()

# Wrapped fetch functions (these are what your code will call)
def fetch_intraday(ticker, period="1d", interval="5m"):
    return fetch_with_retry_and_throttle(fetch_intraday_original, ticker, period, interval)

def fetch_daily(ticker, period="15d"):
    return fetch_with_retry_and_throttle(fetch_daily_original, ticker, period)

# -----------------------
# MARKET UNIVERSE HELPERS
# -----------------------
def get_sp500_tickers():
    url = "https://en.wikipedia.org/wiki/List_of_S%26P_500_companies"
    try:
        r = session.get(url, timeout=15)
        r.raise_for_status()
        tables = pd.read_html(StringIO(r.text))
        for t in tables:
            if 'Symbol' in t.columns and t.shape[0] > 100:
                tickers = t['Symbol'].tolist()
                tickers = [x.replace('.', '-') for x in tickers]
                return tickers
    except Exception as e:
        print("SP500 fetch error:", e)
    return []

def get_yahoo_top_gainers(count=100):
    url = f"https://finance.yahoo.com/screener/predefined/day_gainers?count={count}&offset=0"
    try:
        r = session.get(url, timeout=15)
        r.raise_for_status()
        text = r.text
        pattern = re.compile(r'\"symbol\"\:\"([A-Z0-9\.\-]+)\"')
        tickers = pattern.findall(text)
        tickers = list(set([t.replace('.', '-') for t in tickers]))
        # Filter out invalid symbols (like $TD-TO)
        valid_tickers = []
        for ticker in tickers:
            # Remove any symbols with $ or other invalid characters
            if ticker.startswith('$') or '-' in ticker:
                # Some Canadian stocks have .TO suffix, handle them properly
                if '.TO' in ticker:
                    valid_tickers.append(ticker.replace('.TO', '-TO'))
                elif '-TO' in ticker:
                    valid_tickers.append(ticker)
                else:
                    continue
            else:
                valid_tickers.append(ticker)
        return valid_tickers
    except Exception as e:
        print("Yahoo gainers fetch error:", e)
        return []

def clean_universe(tickers):
    """Remove invalid symbols from universe"""
    cleaned = []
    invalid_patterns = [
        r'^\$',  # Starts with $
        r'[^\w\.-]',  # Contains invalid characters
        r'\.{2,}',  # Multiple dots
        r'^\.|\.$',  # Starts or ends with dot
    ]
    
    for ticker in tickers:
        is_valid = True
        for pattern in invalid_patterns:
            if re.search(pattern, ticker):
                is_valid = False
                break
        
        if is_valid and len(ticker) > 0 and len(ticker) < 10:  # Reasonable ticker length
            cleaned.append(ticker)
    
    return cleaned

# -----------------------
# PATTERN CHECKS (your code) - UNCHANGED
# -----------------------
def check_pattern1(ticker, daily_df):
    # Pattern 1: 3 green days, then 1 red day, runup between RUNUP_MIN..RUNUP_MAX, volume spike
    if daily_df.shape[0] < 6:
        return None
    closes = daily_df['Close'].iloc[-6:-1].reset_index(drop=True)  # 5 days: idx 0..4 (we'll use 0..4)
    vols = daily_df['Volume'].iloc[-6:-1].reset_index(drop=True)
    # require first 3 of those 4 to be green (i.e., days 0->1,1->2,2->3)
    green_days = all(closes[i] > closes[i-1] for i in range(1,4))
    runup = (closes.iloc[3] - closes.iloc[0]) / closes.iloc[0] if closes.iloc[0] > 0 else 0
    last_day_red = closes.iloc[4] < closes.iloc[3]
    vol_today = vols.iloc[4]
    vol_avg = daily_df['Volume'].tail(15).mean() if daily_df.shape[0] >= 15 else daily_df['Volume'].mean()
    vol_rel = vol_today / vol_avg if vol_avg and vol_avg > 0 else 0
    if green_days and last_day_red and RUNUP_MIN <= runup <= RUNUP_MAX and vol_rel > VOLUME_REL_THRESHOLD:
        return {
            'ticker': ticker,
            'pattern': 'Pattern 1',
            'runup_pct': runup*100,
            'volume_rel': vol_rel,
            'close_today': closes.iloc[4],
            'close_yesterday': closes.iloc[3]
        }
    return None

def check_pattern2(ticker, daily_df, intraday_df):
    # Pattern2: large premarket gap up, large premarket volume, then big intraday dip
    if daily_df.shape[0] < 2 or intraday_df.empty:
        return None
    prev_close = daily_df['Close'].iloc[-2]
    today_open = daily_df['Open'].iloc[-1]
    gap = (today_open - prev_close) / prev_close if prev_close > 0 else 0
    # approximate "premarket" using earliest intraday bars (first N bars)
    first_bars = intraday_df.head(6)
    premarket_high = first_bars['High'].max() if not first_bars.empty else 0
    premarket_vol = first_bars['Volume'].sum() if not first_bars.empty else 0
    intraday_high = intraday_df['High'].max()
    intraday_low = intraday_df['Low'].min()
    dip_pct = (intraday_high - intraday_low) / intraday_high if intraday_high > 0 else 0
    if gap >= PREMARKET_GAP_THRESHOLD and premarket_vol > PREMARKET_VOL_THRESHOLD and dip_pct >= 0.10:
        return {
            'ticker': ticker,
            'pattern': 'Pattern 2',
            'gap_pct': gap*100,
            'premarket_vol': premarket_vol,
            'dip_pct': dip_pct*100,
            'intraday_high': intraday_high,
            'intraday_low': intraday_low
        }
    return None

def check_pattern3(ticker, daily_df, intraday_df):
    """Pattern 3: Momentum Reversal Long - two down days then reversal with volume spike"""
    if daily_df.shape[0] < 4:  # Need at least 4 days for pattern
        return None
    
    # Get last 3 days of closes
    closes = daily_df['Close'].iloc[-4:-1].reset_index(drop=True)  # Days: 0 (3 days ago), 1 (2 days ago), 2 (yesterday)
    vols = daily_df['Volume'].iloc[-4:-1].reset_index(drop=True)
    
    # Check for two consecutive down days (day1 < day0 and day2 < day1)
    two_down_days = (closes.iloc[1] < closes.iloc[0]) and (closes.iloc[2] < closes.iloc[1])
    
    if not two_down_days:
        return None
    
    # Get current day data from intraday
    if intraday_df.empty:
        return None
    
    current_price = float(intraday_df['Close'].iloc[-1])
    current_vol = intraday_df['Volume'].sum() if not intraday_df.empty else vols.iloc[2]
    
    # Check for reversal: current price > yesterday's close
    reversal = current_price > closes.iloc[2]
    
    # Volume check: current volume > 10% above 5-day average
    vol_avg = daily_df['Volume'].tail(5).mean() if daily_df.shape[0] >= 5 else daily_df['Volume'].mean()
    vol_spike = current_vol > (vol_avg * MOMENTUM_VOLUME_THRESHOLD)
    
    if reversal and vol_spike:
        return {
            'ticker': ticker,
            'pattern': 'Pattern 3',
            'reversal_pct': ((current_price - closes.iloc[2]) / closes.iloc[2]) * 100,
            'volume_spike': current_vol / vol_avg if vol_avg > 0 else 1.0,
            'current_price': current_price,
            'yesterday_close': closes.iloc[2]
        }
    return None

# -----------------------
# IBKR helpers (shortable checks & order placement) - UNCHANGED
# -----------------------
def connect_ib(max_attempts=4):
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
                except Exception:
                    pass
                print("Connected to IB.")
                return True
        except Exception as e:
            print("IB connect error:", e)
        time.sleep(delay)
        delay = min(delay*2, 30)
    return ib.isConnected()

def parse_shortable_from_ticker(ticker):
    try:
        for attr in ("shortableShares", "shortable", "availableShortable", "shortableQty"):
            val = getattr(ticker, attr, None)
            if val:
                try:
                    if float(val) > 0:
                        return True
                except Exception:
                    if isinstance(val, (int, bool)) and val:
                        return True
        ticks = getattr(ticker, "ticks", None)
        if ticks:
            for t in ticks:
                if getattr(t, "tickType", None) in (236,):
                    try:
                        if float(getattr(t, "value", 0)) > 0:
                            return True
                    except Exception:
                        pass
    except Exception:
        pass
    return False

def is_shortable(contract, wait_seconds=1.0):
    try:
        try:
            ib.reqMarketDataType(3)
        except Exception:
            pass
        ticker = ib.reqMktData(contract, '', False, False)
        time.sleep(wait_seconds)
        result = parse_shortable_from_ticker(ticker)
        try:
            ib.cancelMktData(ticker)
        except Exception:
            pass
        try:
            ib.reqMarketDataType(1)
        except Exception:
            pass
        return result
    except Exception as e:
        print("Shortable check error:", e)
        return False

def place_short_limit_with_bracket(contract, qty, entry_price, take_pct=0.35, stop_price=None, note=""):
    global daily_order_count, active_symbols
    
    if daily_order_count >= MAX_DAILY_ORDERS:
        print("Daily order cap reached; skipping.")
        log_row([datetime.now().isoformat(), 'ORDER_CAP_REACHED', contract.symbol, qty, entry_price, '', '', note])
        return False
    
    if qty <= 0:
        return False
    
    # Check if we already have an active order for this symbol
    if contract.symbol in active_symbols:
        print(f"{contract.symbol} already has active order; skipping.")
        return False

    # Automatic approval - no interactive confirmation
    print(f"AUTO APPROVED SHORT {contract.symbol} qty={qty} @ limit {entry_price:.2f}")

    # shortable check
    if not is_shortable(contract):
        print(f"{contract.symbol} not shortable; skipping.")
        log_row([datetime.now().isoformat(), 'NOT_SHORTABLE', contract.symbol, qty, '', '', '', note])
        return False

    try:
        parent = LimitOrder('SELL', qty, entry_price)
        trade = ib.placeOrder(contract, parent)
        print(f"Placed SELL limit {contract.symbol} @{entry_price} x{qty}")
        time.sleep(1.0)

        # determine entry price (actual avg fill if available)
        entry_price_actual = None
        try:
            if hasattr(trade, 'orderStatus') and getattr(trade.orderStatus, 'avgFillPrice', None):
                entry_price_actual = trade.orderStatus.avgFillPrice
        except Exception:
            entry_price_actual = None
        if not entry_price_actual:
            entry_price_actual = entry_price

        # compute TP & stop
        take_price = round(entry_price_actual * (1.0 - take_pct), 2)
        if not stop_price:
            stop_price = round(entry_price_actual * 1.02, 2)

        # place children in bracket
        take_child = LimitOrder('BUY', qty, take_price)
        take_child.parentId = parent.orderId
        take_child.transmit = False
        stop_child = StopOrder('BUY', qty, stop_price)
        stop_child.parentId = parent.orderId
        stop_child.transmit = True
        ib.placeOrder(contract, take_child)
        ib.placeOrder(contract, stop_child)

        daily_order_count += 1
        active_symbols.add(contract.symbol)
        log_row([datetime.now().isoformat(), 'SHORT_OPEN', contract.symbol, qty, entry_price_actual, take_price, stop_price, note])
        print(f"Bracket placed: TP={take_price} | STOP={stop_price}")
        return True
    except Exception as e:
        print(f"Error placing short order for {contract.symbol}: {e}")
        log_row([datetime.now().isoformat(), 'ORDER_ERROR', contract.symbol, qty, entry_price, '', '', f"{note} - Error: {e}"])
        return False

def place_long_limit_with_bracket(contract, qty, entry_price, take_pct=0.10, stop_pct=0.05, note=""):
    global daily_order_count, active_symbols
    
    if daily_order_count >= MAX_DAILY_ORDERS:
        print("Daily order cap reached; skipping.")
        log_row([datetime.now().isoformat(), 'ORDER_CAP_REACHED', contract.symbol, qty, entry_price, '', '', note])
        return False
    
    if qty <= 0:
        return False
    
    # Check if we already have an active order for this symbol
    if contract.symbol in active_symbols:
        print(f"{contract.symbol} already has active order; skipping.")
        return False

    # Automatic approval - no interactive confirmation
    print(f"AUTO APPROVED LONG {contract.symbol} qty={qty} @ limit {entry_price:.2f}")

    try:
        parent = LimitOrder('BUY', qty, entry_price)
        trade = ib.placeOrder(contract, parent)
        print(f"Placed BUY limit {contract.symbol} @{entry_price} x{qty}")
        time.sleep(1.0)

        # determine entry price (actual avg fill if available)
        entry_price_actual = None
        try:
            if hasattr(trade, 'orderStatus') and getattr(trade.orderStatus, 'avgFillPrice', None):
                entry_price_actual = trade.orderStatus.avgFillPrice
        except Exception:
            entry_price_actual = None
        if not entry_price_actual:
            entry_price_actual = entry_price

        # compute TP & stop
        take_price = round(entry_price_actual * (1.0 + take_pct), 2)
        stop_price = round(entry_price_actual * (1.0 - stop_pct), 2)

        # place children in bracket
        take_child = LimitOrder('SELL', qty, take_price)
        take_child.parentId = parent.orderId
        take_child.transmit = False
        stop_child = StopOrder('SELL', qty, stop_price)
        stop_child.parentId = parent.orderId
        stop_child.transmit = True
        ib.placeOrder(contract, take_child)
        ib.placeOrder(contract, stop_child)

        daily_order_count += 1
        active_symbols.add(contract.symbol)
        log_row([datetime.now().isoformat(), 'LONG_OPEN', contract.symbol, qty, entry_price_actual, take_price, stop_price, note])
        print(f"Bracket placed: TP={take_price} | STOP={stop_price}")
        return True
    except Exception as e:
        print(f"Error placing long order for {contract.symbol}: {e}")
        log_row([datetime.now().isoformat(), 'ORDER_ERROR', contract.symbol, qty, entry_price, '', '', f"{note} - Error: {e}"])
        return False

# -----------------------
# INTRADAY WORKFLOW
# -----------------------
def size_for_trade(price):
    if price <= 0:
        return 0
    qty = int(CASH_PER_TRADE // price)
    qty = min(qty, MAX_SHARES_PER_ORDER)
    return qty

def process_ticker_for_patterns(ticker):
    try:
        daily_df = fetch_daily(ticker, period="15d")
        if daily_df.empty:
            return None
        
        # Skip if symbol already has active order
        if ticker in active_symbols:
            return None
        
        intraday_df = fetch_intraday(ticker, period="1d", interval="5m")
        current_price = float(daily_df['Close'].iloc[-1])
        p1 = check_pattern1(ticker, daily_df)
        p2 = check_pattern2(ticker, daily_df, intraday_df)
        p3 = check_pattern3(ticker, daily_df, intraday_df)
        actions = []

        if p1:
            # Pattern1 -> Short at open (we assume script runs around open)
            contract = Stock(ticker, 'SMART', 'USD')
            try:
                # FIX: Use sync version, not async
                ib.qualifyContracts(contract)
            except Exception as e:
                print(f"Qualify contract error for {ticker}: {e}")
                pass
            # compute limit entry slightly inside market
            # try to get live last
            try:
                t = ib.reqMktData(contract, '', False, False)
                time.sleep(0.5)
                last = getattr(t, 'last', None) or getattr(t, 'close', None) or current_price
                try:
                    ib.cancelMktData(t)
                except Exception:
                    pass
            except Exception:
                last = current_price
            entry_price = limit_price_offset('SELL', float(last))
            qty = size_for_trade(current_price)
            note = f"Pattern1 runup={p1['runup_pct']:.1f}% vol_rel={p1['volume_rel']:.2f}"
            actions.append(('Pattern1', contract, qty, entry_price, note, 'SHORT'))

        if p2:
            # Pattern2 -> wait for red / dip intraday.
            intr_high = p2['intraday_high']
            intr_low = p2['intraday_low']
            # get current last price from intraday_df
            if not intraday_df.empty:
                last_price = float(intraday_df['Close'].iloc[-1])
            else:
                last_price = current_price
            dip_triggered = last_price < (intr_high * 0.95)
            contract = Stock(ticker, 'SMART', 'USD')
            try:
                ib.qualifyContracts(contract)
            except Exception:
                pass
            if dip_triggered:
                entry_price = limit_price_offset('SELL', last_price)
                qty = size_for_trade(current_price)
                note = f"Pattern2 gap={p2['gap_pct']:.1f}% dip={p2['dip_pct']:.1f}% preVol={p2['premarket_vol']}"
                actions.append(('Pattern2_triggered', contract, qty, entry_price, note, 'SHORT'))

        if p3:
            # Pattern3 -> Momentum Reversal Long
            contract = Stock(ticker, 'SMART', 'USD')
            try:
                ib.qualifyContracts(contract)
            except Exception:
                pass
            
            # Get current price for entry
            if not intraday_df.empty:
                last_price = float(intraday_df['Close'].iloc[-1])
            else:
                last_price = current_price
                
            entry_price = limit_price_offset('BUY', last_price)
            qty = size_for_trade(current_price)
            note = f"Pattern3 reversal={p3['reversal_pct']:.1f}% vol_spike={p3['volume_spike']:.2f}"
            actions.append(('Pattern3', contract, qty, entry_price, note, 'LONG'))

        return actions

    except Exception as e:
        print(f"Error processing {ticker}: {e}")
        return None

# -----------------------
# ENHANCED MAIN LOOP WITH BATCH PROCESSING
# -----------------------
def main_loop(universe, test_once=False):
    global daily_order_count, active_symbols
    print("Connecting to IB...")
    if not connect_ib():
        print("Failed to connect to IB. Exiting.")
        return
    
    print("Starting intraday scanning loop with rate limiting protection.")
    print(f"TRADING MODE: AUTOMATIC - Trades will execute without confirmation")
    print(f"Rate limiting: {YF_RETRY_ATTEMPTS} retries, {YF_BASE_DELAY}s base delay")
    print(f"Batch processing: {YF_BATCH_SIZE} tickers per batch, {YF_BATCH_DELAY}s between batches")
    
    try:
        while True:
            start = datetime.now()
            print(f"\nScan at {start.strftime('%Y-%m-%d %H:%M:%S')}, universe size {len(universe)}")
            
            # Clean active symbols periodically (remove symbols that might have been closed)
            if len(active_symbols) > 50:
                active_symbols = set(list(active_symbols)[-50:])
            
            # Process tickers in batches to avoid overwhelming Yahoo Finance
            processed = 0
            batch_num = 0
            
            for i in range(0, len(universe), YF_BATCH_SIZE):
                batch_num += 1
                batch = universe[i:i+YF_BATCH_SIZE]
                print(f"\nProcessing batch {batch_num}: {len(batch)} tickers (total processed: {processed}/{len(universe)})")
                
                batch_start = datetime.now()
                
                # Process this batch using ThreadPoolExecutor
                with ThreadPoolExecutor(max_workers=THREADS) as ex:
                    futures = {ex.submit(process_ticker_for_patterns, t): t for t in batch}
                    for fut in as_completed(futures):
                        t = futures[fut]
                        try:
                            res = fut.result()
                            if res:
                                for act in res:
                                    tag, contract, qty, entry_price, note, side = act
                                    if qty <= 0:
                                        print(f"Skipping {contract.symbol} qty 0")
                                        continue
                                    
                                    print(f"Action: {tag} {contract.symbol} qty={qty} limit={entry_price} side={side} note={note}")
                                    
                                    if side == 'SHORT':
                                        # compute stop: above prev close by small buffer
                                        prev_close, _, _ = get_prev_close_and_today_high(contract.symbol)
                                        stop_price = round(prev_close + 0.01, 2) if prev_close else round(entry_price * 1.02, 2)
                                        placed = place_short_limit_with_bracket(contract, qty, entry_price, take_pct=0.35, stop_price=stop_price, note=note)
                                    else:  # LONG
                                        placed = place_long_limit_with_bracket(contract, qty, entry_price, take_pct=0.10, stop_pct=0.05, note=note)
                                    
                                    if placed:
                                        print(f"Placed trade for {contract.symbol} ({tag})")
                                    else:
                                        print(f"Did not place trade for {contract.symbol} ({tag})")
                        except Exception as e:
                            print(f"Ticker future error for {t}: {e}")
                
                processed += len(batch)
                batch_duration = (datetime.now() - batch_start).total_seconds()
                
                # Add delay between batches (unless this is the last batch)
                if i + YF_BATCH_SIZE < len(universe):
                    print(f"Batch {batch_num} completed in {batch_duration:.1f}s. Waiting {YF_BATCH_DELAY}s before next batch...")
                    time.sleep(YF_BATCH_DELAY)
                else:
                    print(f"Final batch {batch_num} completed in {batch_duration:.1f}s.")

            total_duration = (datetime.now() - start).total_seconds()
            print(f"\nFull scan completed in {total_duration:.1f}s. Sleeping {REFRESH_MINUTES}min...")
            
            if test_once:
                print("Test once mode — exiting after one pass.")
                return
                
            time.sleep(REFRESH_MINUTES * 60)

    except KeyboardInterrupt:
        print("Stopped by user.")
    except Exception as e:
        print("Fatal error in main loop:", e)
        traceback.print_exc()
    finally:
        try:
            ib.disconnect()
        except Exception:
            pass

# helper to fetch prev close & today high (used for stop calc)
def get_prev_close_and_today_high(symbol):
    try:
        contract = Stock(symbol, 'SMART', 'USD')
        ib.qualifyContracts(contract)
        bars_1d = ib.reqHistoricalData(contract, endDateTime='', durationStr='2 D', barSizeSetting='1 day', whatToShow='TRADES', useRTH=True, formatDate=1)
        prev_close = None
        if len(bars_1d) >= 2:
            prev_close = bars_1d[-2].close
        bars_1m = ib.reqHistoricalData(contract, endDateTime='', durationStr='1 D', barSizeSetting='1 min', whatToShow='TRADES', useRTH=True, formatDate=1)
        today_high = max([b.high for b in bars_1m]) if bars_1m else None
        return prev_close, today_high, contract
    except Exception:
        return None, None, Stock(symbol, 'SMART', 'USD')

# -----------------------
# ENTRY POINT
# -----------------------
if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description="Intraday pattern scanner + IBKR shorting (paper).")
    parser.add_argument('--test-now', action='store_true', help='Run one scan immediately and exit (test mode)')
    parser.add_argument('--no-throttle', action='store_true', help='Disable rate limiting throttling (for testing)')
    args = parser.parse_args()

    # Optionally disable throttling for testing
    if args.no_throttle:
        print("WARNING: Rate limiting protection disabled for testing!")
        YF_BATCH_SIZE = 1000  # Process all at once
        YF_BATCH_DELAY = 0
        YF_INDIVIDUAL_DELAY = 0

    sp500 = get_sp500_tickers()
    smallcaps = get_yahoo_top_gainers(count=150)
    all_tickers = list(dict.fromkeys(sp500 + smallcaps))  # dedupe preserving order
    universe = clean_universe(all_tickers)
    
    print(f"Universe size: S&P500 {len(sp500)} + gainers {len(smallcaps)} -> total {len(all_tickers)}")
    print(f"Cleaned universe size: {len(universe)}")

    if args.test_now:
        main_loop(universe, test_once=True)
    else:
        main_loop(universe, test_once=False)
