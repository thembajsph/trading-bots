# test_email_alerts.py
#!/usr/bin/env python3
from bot_tracker import PerformanceTracker, EmailReporter
import time

print("📧 TESTING REAL TRADE ALERTS")
print("="*50)

# Use your email config
EMAIL_CONFIG = {
    "sender_email": "thembajsph1@gmail.com",
    "sender_password": "mrce ubhg fqga xzvv",
    "receiver_email": "thembajsph1@gmail.com",
    "smtp_server": "smtp.gmail.com",
    "smtp_port": 587
}

# Test AlphaBot_01
tracker = PerformanceTracker(
    allocated_capital=100000,
    bot_id="AlphaBot_01"
)

reporter = EmailReporter(EMAIL_CONFIG)
reporter.set_tracker(tracker)

print("\n🤖 Simulating AlphaBot_01 trades:")

# Simulate trade entry
print("1. Sending SHORT OPEN alert...")
reporter.send_trade_alert(
    "SHORT OPEN",
    "TSLA",
    50,
    245.30,
    "Breakout short - PDC: $240.50"
)

time.sleep(2)

# Simulate profitable exit
print("2. Sending profitable TRADE CLOSE alert...")
reporter.send_trade_alert(
    "TRADE CLOSE 🟢",
    "TSLA",
    50,
    240.80,
    "P&L: $225.00 (0.37%) - Target hit"
)

time.sleep(2)

# Simulate losing trade
print("3. Sending losing TRADE CLOSE alert...")
reporter.send_trade_alert(
    "TRADE CLOSE 🔴",
    "AAPL",
    100,
    178.20,
    "P&L: -$130.00 (-0.73%) - Stop loss"
)

print("\n" + "="*50)
print("✅ Test complete! Check your email inbox.")
