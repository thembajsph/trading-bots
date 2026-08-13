# test_real_tracking.py
#!/usr/bin/env python3
"""
Simulate a real trade to test tracking
"""
from bot_tracker import PerformanceTracker, EmailReporter
import time
from datetime import datetime

print("🧪 SIMULATING REAL BOT TRADE")
print("="*60)

# Use AlphaBot_01 configuration
EMAIL_CONFIG = {
    "sender_email": "thembajsph1@gmail.com",
    "sender_password": "mrce ubhg fqga xzvv",
    "receiver_email": "thembajsph1@gmail.com",
    "smtp_server": "smtp.gmail.com",
    "smtp_port": 587
}

tracker = PerformanceTracker(
    allocated_capital=100000,
    bot_id="AlphaBot_01"
)

reporter = EmailReporter(EMAIL_CONFIG)
reporter.set_tracker(tracker)

# Simulate a REAL trade (not TEST)
symbol = "AAPL"
entry_price = 175.50
quantity = 100
exit_price = 174.80  # $70 loss

print(f"\n1. Simulating SHORT OPEN:")
print(f"   {symbol} SHORT x{quantity} @ ${entry_price:.2f}")
print("   📤 Sending trade alert...")

# Record trade entry
trade_id = tracker.record_trade_entry(symbol, entry_price, quantity, "SHORT")
reporter.send_trade_alert(
    "SHORT OPEN",
    symbol,
    quantity,
    entry_price,
    "PDC break - spike scanner signal"
)

time.sleep(3)

print(f"\n2. Simulating TRADE CLOSE (loss):")
print(f"   {symbol} COVER x{quantity} @ ${exit_price:.2f}")
print("   📤 Sending trade alert...")

# Record trade exit
result = tracker.record_trade_exit(symbol, exit_price)
if result:
    print(f"   📊 P&L: ${result['pnl']:,.2f} ({result['pnl_percent']:.2f}%)")
    pnl_color = "🟢" if result["pnl"] > 0 else "🔴"
    reporter.send_trade_alert(
        f"TRADE CLOSE {pnnl_color}",
        symbol,
        result["quantity"],
        exit_price,
        f"P&L: ${result['pnl']:,.2f} ({result['pnl_percent']:.2f}%)"
    )

# Update equity
tracker.record_equity_snapshot(
    99930,  # Total equity after loss
    50000,  # Cash available
    49930   # Open positions value
)

print("\n" + "="*60)
print("✅ Real trade simulation complete!")
print("Check: python master_control.py")
