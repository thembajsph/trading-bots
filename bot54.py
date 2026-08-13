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
from bot_tracker import PerformanceTracker, EmailReporter, check_and_send_daily_report
warnings.filterwarnings('ignore')

# ========== EMAIL & TRACKING SETUP ==========
from bot_tracker import PerformanceTracker, EmailReporter, check_and_send_daily_report

# CONFIGURE THIS FOR EACH BOT:
BOT_CONFIG = {
    "bot_id": "OptionsBot_04",  # ⚠️ CHANGE THIS FOR EACH BOT!
    "allocated_capital": 100000.00,
    "min_holding_days": 1,
    "daily_report_time": "10:17"
}

EMAIL_CONFIG = {
    "sender_email": "thembajsph1@gmail.com",
    "sender_password": "mrce ubhg fqga xzvv",  # Use Gmail app password
    "receiver_email": "thembajsph1@gmail.com",
    "smtp_server": "smtp.gmail.com",
    "smtp_port": 587,
    "bot_id": BOT_CONFIG["bot_id"],
    "allocated_capital": BOT_CONFIG["allocated_capital"]
}
# ========== END TRACKING SETUP ==========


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
REQUEST_DELAY = 2.0

# Trading Config
REFRESH_MINUTES = 15
MAX_DAILY_ORDERS = 15
CASH_PER_TRADE = 1000
MAX_CONTRACTS_PER_TRADE = 5
RISK_PER_TRADE = 0.015  # 1.5% risk per trade

# IBKR Config
IB_HOST = "127.0.0.1"
IB_PORT = 4002
IB_CLIENT_ID = 16  # Different client ID for Bot 4

# Telegram Notification Config - ADD THIS SECTION
TELEGRAM_BOT_TOKEN = "8517142357:AAEsrfgoUqK8zDVi-zAax8zWJr27tHxkBiI"
TELEGRAM_CHAT_ID = "1940086684"
TELEGRAM_API_URL = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"

# ========== EMAIL & TRACKING SETUP ==========
TRACKING_ENABLED = True
BOT_ID = "OptionsBot_04"  # CHANGE THIS FOR EACH BOT! "Bot_02", "Bot_03", etc.
ALLOCATED_CAPITAL = 100000.00
MIN_HOLDING_DAYS = 1
DAILY_REPORT_TIME = "10:17"

# Logging
LOG_FILE = "kotegawa_options_log.csv"

# -----------------------
# GLOBALS
# -----------------------
session = requests.Session()
ib = IB()
daily_order_count = 0

# User agents for web requests (Same as provided)
USER_AGENTS = [
    'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36',
    'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36',
    'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36',
]

# -----------------------
# TELEGRAM NOTIFICATION FUNCTION - ADD THIS
# -----------------------
def send_telegram_notification(trade_data):
    """
    Send instant Telegram notification for trade execution
    Format: 0   BULL  CALL    15.5   0.21   30123  662  1.34         14.91     3.33
    """
    try:
        # Format the trade data according to your specified format
        message = (
            f"🤖 TRADE EXECUTED - Kotegawa Bot 4\n\n"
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
        
        # Alternative compact format as requested
        compact_message = (
            f"{trade_data['ticker']}  {trade_data['sentiment']}  {trade_data['option_type']}    "
            f"{trade_data['strike']}   {trade_data['entry_price']}   {trade_data['volume']}  "
            f"{trade_data['open_interest']}  {trade_data['iv']}         {trade_data['stock_price']}     "
            f"{trade_data['target_price']}"
        )
        
        payload = {
            'chat_id': TELEGRAM_CHAT_ID,
            'text': compact_message,
            'parse_mode': 'HTML'
        }
        
        response = requests.post(TELEGRAM_API_URL, data=payload, timeout=10)
        
        if response.status_code == 200:
            print(f"✅ Telegram notification sent: {trade_data['ticker']} {trade_data['option_type']} {trade_data['strike']}")
        else:
            print(f"⚠️ Failed to send Telegram notification: {response.status_code}")
            
    except Exception as e:
        print(f"❌ Telegram notification error: {e}")

# -----------------------
# UTILITIES (Same as provided)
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
        

def initialize_tracking():
    """Initialize email and performance tracking"""
    if not TRACKING_ENABLED:
        return None, None
    
    tracker = PerformanceTracker(
        allocated_capital=ALLOCATED_CAPITAL,
        bot_id=BOT_ID
    )
    
    email_config = {
        "sender_email": "thembajsph1@gmail.com",
        "sender_password": "mrce ubhg fqga xzvv",
        "receiver_email": "thembajsph1@gmail.com",
        "smtp_server": "smtp.gmail.com",
        "smtp_port": 587,
        "bot_id": BOT_ID,
        "allocated_capital": ALLOCATED_CAPITAL
    }
    
    reporter = EmailReporter(email_config)
    reporter.set_tracker(tracker)
    
    print(f"✅ Tracking enabled for {BOT_ID} (${ALLOCATED_CAPITAL:,.2f})")
    return tracker, reporter

# Initialize tracking
performance_tracker, email_reporter = initialize_tracking()


def track_trade_entry(symbol, price, qty, side="SHORT"):
    """Record a trade entry"""
    if performance_tracker:
        performance_tracker.record_trade_entry(symbol, price, qty, side)
        if email_reporter:
            email_reporter.send_trade_alert(
                f"{side} OPEN",
                symbol,
                qty,
                price,
                "Trade opened"
            )

def track_trade_exit(symbol, price):
    """Record a trade exit"""
    if performance_tracker:
        result = performance_tracker.record_trade_exit(symbol, price)
        if result and email_reporter:
            pnl_color = "🟢" if result["pnl"] > 0 else "🔴"
            email_reporter.send_trade_alert(
                f"TRADE CLOSE {pnl_color}",
                symbol,
                result["quantity"],
                price,
                f"P&L: ${result['pnl']:,.2f}"
            )        


# -----------------------
# MARKET DATA & SENTIMENT (Same as provided)
# -----------------------
def get_sentiment(ticker):
    """Determine market sentiment for a ticker"""
    for attempt in range(MAX_RETRIES):
        try:
            df = yf.Ticker(ticker).history(period="21d")
            if df.shape[0] < 20: 
                return "Unknown"
            return "Bullish" if df['Close'].iloc[-1] > df['Close'].rolling(20).mean().iloc[-1] else "Bearish"
        except Exception as e:
            time.sleep(2 * (attempt + 1))
    return "Unknown"

def get_market_sentiment():
    """Get overall market sentiment"""
    print("📊 Determining market sentiment...")
    spx = get_sentiment("^GSPC")
    qqq = get_sentiment("QQQ")
    iwm = get_sentiment("IWM")
    
    if spx == "Bullish" and qqq == "Bullish" and iwm == "Bullish":
        sentiment = "Bullish"
    elif spx == "Bearish" and qqq == "Bearish" and iwm == "Bearish":
        sentiment = "Bearish"
    else:
        sentiment = "Neutral"
        
    print(f"Market Sentiment: SPX={spx}, QQQ={qqq}, IWM={iwm} -> {sentiment}")
    return sentiment

def is_price_change_valid(sentiment, change):
    """Validate price change based on sentiment"""
    if sentiment == "Bullish":
        return 1.5 <= change <= 4
    elif sentiment == "Bearish":
        return -5 <= change <= -2
    return False

def is_rising_not_reversing(ticker, sentiment):
    """Check if stock shows consistent momentum"""
    try:
        stock_data = yf.Ticker(ticker).history(period="5d")
        if len(stock_data) < 5:
            return False
            
        recent_prices = stock_data['Close'].tail(5).values
        
        if sentiment == "Bullish":
            return (recent_prices[-1] > recent_prices[-2] > recent_prices[-3])
        else:  # Bearish
            return (recent_prices[-1] < recent_prices[-2] < recent_prices[-3])
            
    except Exception as e:
        return False

# -----------------------
# TICKER UNIVERSE (Same as provided)
# -----------------------
def fetch_all_us_tickers():
    """Fetch comprehensive US ticker list"""
    print("🔄 Fetching US listed tickers...")
    
    all_tickers = {}
    
    # Financial Modeling Prep
    print("📡 Using Financial Modeling Prep API...")
    fmp_tickers = fetch_fmp_tickers()
    all_tickers.update(fmp_tickers)
    time.sleep(REQUEST_DELAY)
    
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
    return clean_tickers

def fetch_fmp_tickers():
    """Fetch tickers from Financial Modeling Prep"""
    try:
        url = "https://financialmodelingprep.com/api/v3/stock/list?apikey=demo"
        response = requests.get(url, headers=get_random_headers(), timeout=15)
        if response.status_code == 200:
            data = response.json()
            tickers = {}
            for item in data[:1000]:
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
    """Fetch index components from Wikipedia"""
    index_urls = {
        "S&P 500": "https://en.wikipedia.org/wiki/List_of_S%26P_500_companies",
        "Dow Jones": "https://en.wikipedia.org/wiki/Dow_Jones_Industrial_Average",
        "NASDAQ-100": "https://en.wikipedia.org/wiki/NASDAQ-100",
        "Russell 2000": "https://en.wikipedia.org/wiki/Russell_2000_Index"
    }
    
    tickers = {}
    for name, url in index_urls.items():
        try:
            headers = get_random_headers()
            response = requests.get(url, headers=headers, timeout=15)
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
                time.sleep(REQUEST_DELAY)
                
        except Exception as e:
            print(f"⚠️ Wikipedia {name} failed: {e}")
            time.sleep(REQUEST_DELAY)
    
    return tickers

# -----------------------
# OPTIONS SCANNING (Enhanced with 2:1 volume to OI ratio)
# -----------------------
def scan_options(ticker, sentiment, sector):
    """Scan for qualified options opportunities"""
    if not ticker or ticker == 'None':
        return []

    try:
        stock = yf.Ticker(ticker)
        df = stock.history(period="2d")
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

        # Get options chain
        exp_dates = stock.options
        if not exp_dates:
            return []

        nearest_exp = exp_dates[0]
        chain = stock.option_chain(nearest_exp)
        opts = chain.calls if sentiment == "Bullish" else chain.puts
        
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
# IBKR INTEGRATION
# -----------------------
def connect_ib(max_attempts=4):
    """Connect to IBKR TWS/Gateway"""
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
                except Exception:
                    pass
                print("✅ Connected to IB for options trading.")
                return True
        except Exception as e:
            print("IB connect error:", e)
        time.sleep(delay)
        delay = min(delay*2, 30)
    return ib.isConnected()

def create_option_contract(ticker, strike, right, expiry):
    """Create IBKR option contract"""
    # Parse expiry date (YYYY-MM-DD to YYYYMMDD)
    if isinstance(expiry, str):
        expiry_date = expiry.replace('-', '')
    else:
        expiry_date = expiry.strftime('%Y%m%d')
    
    contract = Option(ticker, 'SMART', 'USD', strike, right, expiry_date)
    try:
        ib.qualifyContracts(contract)
        return contract
    except Exception as e:
        print(f"❌ Contract qualification failed for {ticker}: {e}")
        return None

def place_option_trade(option_signal, account_value):
    """Place option trade with IBKR"""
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
    contract = create_option_contract(ticker, strike, right, expiry)
    
    if not contract:
        return False
    
    # Get current option price from IBKR
    try:
        tick = ib.reqMktData(contract, '', False, False)
        time.sleep(2)  # Wait for data
        current_price = getattr(tick, 'last', None) or getattr(tick, 'close', None) or option_price
        bid = getattr(tick, 'bid', current_price)
        ask = getattr(tick, 'ask', current_price)
        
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
    
    # Place BUY order
    order = LimitOrder('BUY', contracts, limit_price)
    
    try:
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
            
            # SEND TELEGRAM NOTIFICATION - ADDED THIS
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
# PROGRESS TRACKING (Same as provided)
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
# MAIN TRADING LOOP
# -----------------------
def main_loop(test_once=False):
    """Main options trading loop"""
    global daily_order_count
    
    print("🤖 KOTEGAWA OPTIONS BOT 4 - Starting IBKR Integration")
    print("="*60)
    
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
    print(f"📈 ENHANCED: Volume to OI ratio >= 2:1")  # New requirement
    
    account_value = 100000  # Starting account value
    consecutive_losses = 0
    
    try:
        while True:
            start_time = datetime.now()
            print(f"\n🔄 Options Scan at {start_time.strftime('%Y-%m-%d %H:%M:%S')}")
            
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
                        
                        # Simple win/loss tracking (in real trading, track actual P&L)
                        if random.random() < 0.6:  # Assume 60% win rate
                            consecutive_losses = 0
                        else:
                            consecutive_losses += 1
                
            else:
                print("🚫 No qualified options opportunities found")
            
            # Summary
            duration = (datetime.now() - start_time).total_seconds()
            print(f"\n📊 Scan Summary: {signals_found} signals found, {trades_placed} trades placed")
            print(f"📈 Daily orders: {daily_order_count}/{MAX_DAILY_ORDERS}")
            print(f"⏱ Scan completed in {duration:.1f}s")
            
            if test_once:
                print("🧪 Test mode - exiting after one scan")
                break
                
            print(f"💤 Sleeping {REFRESH_MINUTES} minutes until next scan...")
            time.sleep(REFRESH_MINUTES * 60)
            
    except KeyboardInterrupt:
        print("\n🛑 Stopped by user")
    except Exception as e:
        print(f"❌ Fatal error in main loop: {e}")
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
    parser = argparse.ArgumentParser(description="Kotegawa Options Trading Bot + IBKR")
    parser.add_argument('--test-now', action='store_true', help='Run one scan immediately and exit (test mode)')
    args = parser.parse_args()

    print("🤖 UNSUAL WHALES MOMENTUM OPTIONS BOT 4 - Cheap Options Strategy")
    print(f"Strategy: Scan for cheap options (<${CHEAP_OPTION_THRESHOLD}) with high volume")
    print(f"Filters: IV > {MIN_IV_THRESHOLD}, Volume > {MIN_OPTION_VOLUME}")
    print(f"ENHANCED: Volume to OI ratio >= 2:1")  # New requirement
    print(f"Risk: {RISK_PER_TRADE*100}% per trade, Max {MAX_CONTRACTS_PER_TRADE} contracts")
    print("="*60)

    if args.test_now:
        main_loop(test_once=True)
    else:
        main_loop(test_once=False)
