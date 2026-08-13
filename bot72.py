#!/usr/bin/env python3
"""
intraday_pattern_ibkr.py

Intraday scanner (Pattern 1, Pattern 2 & Pattern 3) integrated with IBKR (paper)
- Pattern1: First Red Day Bounce Short (short from open)
- Pattern2: Pre-market Breakout + Panic Dip (wait for dip/red then short)
- Pattern3: Momentum Reversal Long (two down days then reversal with volume)
Safety: Limit entries, shortable check, automatic trading, logging.

Added: Time delays between requests (1-2 seconds) and caching for Yahoo Finance data.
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
from functools import lru_cache
from typing import Optional, Dict, Any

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

REFRESH_MINUTES = 5  # 5
THREADS = 8  # 8
MAX_SHARES_PER_ORDER = 200
MAX_DAILY_ORDERS = 30
CASH_PER_TRADE = 2000
LIMIT_OFFSET = 0.03   # absolute $ offset for limit orders (adjust to percent if desired)
LOG_FILE = "intraday_trade_log.csv"

# Cache configuration
CACHE_TTL_SECONDS = 300  # 5 minutes cache TTL
MAX_CACHE_SIZE = 1000  # Maximum number of cached items

# Request delays
MIN_REQUEST_DELAY = 1.0  # seconds
MAX_REQUEST_DELAY = 2.0  # seconds

# IBKR config
IB_HOST = "127.0.0.1"
IB_PORT = 4002   # paper TWS default
IB_CLIENT_ID = 441

# -----------------------
# GLOBALS
# -----------------------
session = requests.Session()
session.headers.update({"User-Agent": "Mozilla/5.0"})
ib = IB()
daily_order_count = 0
active_symbols = set()  # Track symbols with active orders to prevent duplicates

# Cache storage with timestamps
_data_cache: Dict[str, Dict[str, Any]] = {}
_last_request_time = 0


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
            time.sleep(MIN_REQUEST_DELAY - elapsed + random.uniform(0, 0.5))
    
    delay = random.uniform(MIN_REQUEST_DELAY, MAX_REQUEST_DELAY)
    time.sleep(delay)
    _last_request_time = time.time()


def get_cached_data(key: str) -> Optional[Any]:
    """Get data from cache if not expired"""
    if key in _data_cache:
        cached_item = _data_cache[key]
        if time.time() - cached_item['timestamp'] < CACHE_TTL_SECONDS:
            return cached_item['data']
        else:
            # Remove expired cache entry
            del _data_cache[key]
    return None


def set_cached_data(key: str, data: Any):
    """Store data in cache with timestamp"""
    # Limit cache size
    if len(_data_cache) >= MAX_CACHE_SIZE:
        # Remove oldest entries (first 10% of cache)
        keys_to_remove = list(_data_cache.keys())[:MAX_CACHE_SIZE // 10]
        for k in keys_to_remove:
            del _data_cache[k]
    
    _data_cache[key] = {
        'data': data,
        'timestamp': time.time()
    }


# -----------------------
# UTILITIES
# -----------------------
def log_row(row):
    header = ['timestamp', 'action', 'symbol', 'qty', 'entry_price', 'take_price', 'stop_price', 'note']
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
# MARKET UNIVERSE HELPERS
# -----------------------
def get_sp500_tickers():
    """Fetch S&P 500 tickers with caching and delays"""
    cache_key = "sp500_tickers"
    cached = get_cached_data(cache_key)
    if cached is not None:
        return cached
    
    url = "https://en.wikipedia.org/wiki/List_of_S%26P_500_companies"
    try:
        add_request_delay()
        r = session.get(url, timeout=15)
        r.raise_for_status()
        tables = pd.read_html(StringIO(r.text))
        for t in tables:
            if 'Symbol' in t.columns and t.shape[0] > 100:
                tickers = t['Symbol'].tolist()
                tickers = [x.replace('.', '-') for x in tickers]
                set_cached_data(cache_key, tickers)
                return tickers
    except Exception as e:
        print("SP500 fetch error:", e)
    return []


def get_yahoo_top_gainers(count=100):
    """Fetch Yahoo top gainers with caching and delays"""
    cache_key = f"yahoo_gainers_{count}"
    cached = get_cached_data(cache_key)
    if cached is not None:
        return cached
    
    url = f"https://finance.yahoo.com/screener/predefined/day_gainers?count={count}&offset=0"
    try:
        add_request_delay()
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
        set_cached_data(cache_key, valid_tickers)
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
# PATTERN CHECKS (your code with caching)
# -----------------------
@lru_cache(maxsize=100)
def fetch_intraday_cached(ticker, period="1d", interval="5m"):
    """Cached version of fetch_intraday"""
    cache_key = f"intraday_{ticker}_{period}_{interval}"
    cached = get_cached_data(cache_key)
    if cached is not None:
        return cached.copy()  # Return a copy to prevent modification of cached data
    
    try:
        add_request_delay()
        df = yf.Ticker(ticker).history(period=period, interval=interval, prepost=True)
        if df.empty:
            print(f"{ticker}: No intraday data available")
        else:
            set_cached_data(cache_key, df.copy())
        return df
    except Exception as e:
        print(f"{ticker}: Intraday fetch error: {e}")
        return pd.DataFrame()


@lru_cache(maxsize=100)
def fetch_daily_cached(ticker, period="15d"):
    """Cached version of fetch_daily"""
    cache_key = f"daily_{ticker}_{period}"
    cached = get_cached_data(cache_key)
    if cached is not None:
        return cached.copy()  # Return a copy to prevent modification of cached data
    
    try:
        add_request_delay()
        df = yf.Ticker(ticker).history(period=period)
        if df.empty:
            print(f"{ticker}: possibly delisted; no price data found  (period={period})")
        else:
            set_cached_data(cache_key, df.copy())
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


def fetch_intraday(ticker, period="1d", interval="5m"):
    """Wrapper for cached intraday fetch"""
    return fetch_intraday_cached(ticker, period, interval)


def fetch_daily(ticker, period="15d"):
    """Wrapper for cached daily fetch"""
    return fetch_daily_cached(ticker, period)


def check_pattern1(ticker, daily_df):
    # Pattern 1: 3 green days, then 1 red day, runup between RUNUP_MIN..RUNUP_MAX, volume spike
    if daily_df.shape[0] < 6:
        return None
    closes = daily_df['Close'].iloc[-6:-1].reset_index(drop=True)  # 5 days: idx 0..4 (we'll use 0..4)
    vols = daily_df['Volume'].iloc[-6:-1].reset_index(drop=True)
    # require first 3 of those 4 to be green (i.e., days 0->1,1->2,2->3)
    green_days = all(closes[i] > closes[i - 1] for i in range(1, 4))
    runup = (closes.iloc[3] - closes.iloc[0]) / closes.iloc[0] if closes.iloc[0] > 0 else 0
    last_day_red = closes.iloc[4] < closes.iloc[3]
    vol_today = vols.iloc[4]
    vol_avg = daily_df['Volume'].tail(15).mean() if daily_df.shape[0] >= 15 else daily_df['Volume'].mean()
    vol_rel = vol_today / vol_avg if vol_avg and vol_avg > 0 else 0
    if green_days and last_day_red and RUNUP_MIN <= runup <= RUNUP_MAX and vol_rel > VOLUME_REL_THRESHOLD:
        return {
            'ticker': ticker,
            'pattern': 'Pattern 1',
            'runup_pct': runup * 100,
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
            'gap_pct': gap * 100,
            'premarket_vol': premarket_vol,
            'dip_pct': dip_pct * 100,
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
# IBKR helpers (shortable checks & order placement)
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
        delay = min(delay * 2, 30)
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
        # Add small random delay before processing each ticker
        time.sleep(random.uniform(0.1, 0.5))
        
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
# MAIN LOOP
# -----------------------
def main_loop(universe, test_once=False):
    global daily_order_count, active_symbols
    print("Connecting to IB...")
    if not connect_ib():
        print("Failed to connect to IB. Exiting.")
        return

    print("Starting intraday scanning loop.")
    print(f"TRADING MODE: AUTOMATIC - Trades will execute without confirmation")
    print(f"CACHE TTL: {CACHE_TTL_SECONDS} seconds")
    print(f"REQUEST DELAYS: {MIN_REQUEST_DELAY}-{MAX_REQUEST_DELAY} seconds")

    try:
        while True:
            start = datetime.now()
            print(f"\nScan at {start.strftime('%Y-%m-%d %H:%M:%S')}, universe size {len(universe)}")
            print(f"Cache size: {len(_data_cache)} items")

            # Clean active symbols periodically (remove symbols that might have been closed)
            # This is a simple approach - you might want to check actual order status instead
            if len(active_symbols) > 50:  # Keep only recent 50 symbols
                active_symbols = set(list(active_symbols)[-50:])

            with ThreadPoolExecutor(max_workers=THREADS) as ex:
                futures = {ex.submit(process_ticker_for_patterns, t): t for t in universe}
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

            duration = (datetime.now() - start).total_seconds()
            print(f"Scan completed in {duration:.1f}s. Sleeping {REFRESH_MINUTES}min...")
            
            # Clear cache if it's getting too large
            if len(_data_cache) > MAX_CACHE_SIZE * 1.5:
                print("Clearing cache due to size...")
                _data_cache.clear()
            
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
    parser.add_argument('--clear-cache', action='store_true', help='Clear all cached data before starting')
    args = parser.parse_args()

    if args.clear_cache:
        _data_cache.clear()
        fetch_intraday_cached.cache_clear()
        fetch_daily_cached.cache_clear()
        print("Cache cleared.")

    # Add initial delay before starting
    print("Starting with initial delay...")
    time.sleep(random.uniform(MIN_REQUEST_DELAY, MAX_REQUEST_DELAY))

    sp500 = get_sp500_tickers()
    time.sleep(random.uniform(MIN_REQUEST_DELAY, MAX_REQUEST_DELAY))
    
    smallcaps = get_yahoo_top_gainers(count=150)
    all_tickers = list(dict.fromkeys(sp500 + smallcaps))  # dedupe preserving order
    universe = clean_universe(all_tickers)

    print(f"Universe size: S&P500 {len(sp500)} + gainers {len(smallcaps)} -> total {len(all_tickers)}")
    print(f"Cleaned universe size: {len(universe)}")

    if args.test_now:
        main_loop(universe, test_once=True)
    else:
        main_loop(universe, test_once=False)
