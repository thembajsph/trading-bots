# check_real_ibkr_trades.py
#!/usr/bin/env python3
"""
Check REAL IBKR trades from today
"""
from ib_insync import IB, Stock
from datetime import datetime, date
import time

print("🔍 CHECKING REAL IBKR TRADES")
print("="*60)

# Connect to IBKR
ib = IB()
try:
    ib.connect('127.0.0.1', 4002, clientId=999, timeout=10)
    print("✅ Connected to IBKR")
    
    # Get today's date
    today = date.today()
    print(f"📅 Looking for trades from: {today}")
    
    # Get executions (fills)
    print("📊 Fetching executions...")
    executions = ib.executions()
    
    if not executions:
        print("❌ No executions found in IBKR")
    else:
        print(f"📈 Found {len(executions)} total executions")
        
        # Filter for today
        today_executions = [e for e in executions if e.time.date() == today]
        print(f"📅 Today's executions: {len(today_executions)}")
        
        if today_executions:
            print("\n📋 TODAY'S TRADES:")
            print("-"*60)
            
            # Group by symbol
            trades = {}
            for exec in today_executions:
                symbol = exec.contract.symbol
                if symbol not in trades:
                    trades[symbol] = []
                trades[symbol].append(exec)
            
            # Display each trade
            total_pnl = 0
            for symbol, execs in trades.items():
                print(f"\n{symbol}:")
                
                # Sort by time
                execs.sort(key=lambda x: x.time)
                
                position = 0
                entry_price = 0
                entry_qty = 0
                trade_pnl = 0
                
                for exec in execs:
                    print(f"  {exec.time.strftime('%H:%M:%S')}: {exec.side} {exec.shares} @ ${exec.price:.2f}")
                    
                    if exec.side in ['SLD', 'SSHORT']:  # Sell/Short
                        if position == 0:  # New position
                            entry_price = exec.price
                            entry_qty = exec.shares
                            position = -exec.shares
                        else:
                            position -= exec.shares
                    
                    elif exec.side == 'BOT':  # Buy
                        if position < 0:  # Covering short
                            # Calculate P&L for this partial cover
                            cover_pnl = (entry_price - exec.price) * min(exec.shares, abs(position))
                            trade_pnl += cover_pnl
                            position += exec.shares
                
                if trade_pnl != 0:
                    print(f"  📊 Trade P&L: ${trade_pnl:.2f}")
                    total_pnl += trade_pnl
            
            print(f"\n{'='*60}")
            print(f"💰 TOTAL DAY P&L: ${total_pnl:.2f}")
            print(f"📊 TOTAL TRADES: {len(trades)} symbols")
        
        else:
            print("\n📭 No trades today")
    
    # Also check open positions
    print("\n📦 CHECKING OPEN POSITIONS:")
    positions = ib.positions()
    
    if positions:
        print(f"Found {len(positions)} open positions:")
        for pos in positions:
            print(f"  {pos.contract.symbol}: {pos.position} shares @ ${pos.avgCost:.2f}")
    else:
        print("No open positions")
    
    ib.disconnect()
    
except Exception as e:
    print(f"❌ Error: {e}")
