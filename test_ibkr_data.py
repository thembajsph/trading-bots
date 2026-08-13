#!/usr/bin/env python3
"""
test_ibkr_scanner.py - Test IBKR scanner integration
"""

import sys
sys.path.append('.')

from ib_insync import IB, Stock
import pandas as pd

# Mock the analyze_ticker function for testing
def test_analyze_ticker(ticker):
    ib = IB()
    ib.connect('127.0.0.1', 4002, clientId=888)
    ib.reqMarketDataType(3)  # Delayed data
    
    contract = Stock(ticker, 'SMART', 'USD')
    
    try:
        ib.qualifyContracts(contract)
        print(f"✅ {ticker}: Contract qualified")
        
        # Get historical data
        bars = ib.reqHistoricalData(
            contract,
            endDateTime='',
            durationStr='25 D',
            barSizeSetting='1 day',
            whatToShow='TRADES',
            useRTH=True,
            formatDate=1,
            timeout=30
        )
        
        if len(bars) < 3:
            print(f"❌ {ticker}: Insufficient data ({len(bars)} bars)")
            return None
        
        # Calculate min/max
        lows = [bar.low for bar in bars]
        highs = [bar.high for bar in bars]
        
        min_price = min(lows)
        max_price = max(highs)
        current_price = bars[-1].close
        
        percent_gain = ((max_price - min_price) / min_price) * 100
        
        print(f"📊 {ticker}: Min=${min_price:.2f}, Max=${max_price:.2f}, Current=${current_price:.2f}, Gain={percent_gain:.1f}%")
        
        if percent_gain >= 100:  # Your threshold
            return {
                'Ticker': ticker,
                'MinPrice': min_price,
                'MaxPrice': max_price,
                'CurrentPrice': current_price,
                'PercentGain': percent_gain
            }
        
        return None
        
    except Exception as e:
        print(f"❌ {ticker}: Error - {e}")
        return None
    finally:
        ib.disconnect()

# Test with a few symbols
test_symbols = ['AAPL', 'MSFT', 'GOOGL', 'AMZN', 'TSLA']

print("🧪 Testing IBKR scanner integration...\n")

for symbol in test_symbols:
    result = test_analyze_ticker(symbol)
    if result:
        print(f"🎯 PASSED: {symbol} - {result['PercentGain']:.1f}% gain")
    print()

print("✅ Test complete!")
