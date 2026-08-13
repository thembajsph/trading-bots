# test_all_emails.py
#!/usr/bin/env python3
"""
Test email for all 5 bots
"""
from bot_tracker import PerformanceTracker, EmailReporter
import time

print("📧 TESTING EMAILS FOR ALL BOTS")
print("="*50)

EMAIL_CONFIG = {
    "sender_email": "thembajsph1@gmail.com",
    "sender_password": "mrce ubhg fqga xzvv",
    "receiver_email": "thembajsph1@gmail.com",
    "smtp_server": "smtp.gmail.com",
    "smtp_port": 587
}

bots = [
    {"id": "AlphaBot_01", "capital": 100000},
    {"id": "PatternBot_02", "capital": 100000},
    {"id": "KotegawaBot_03", "capital": 100000},
    {"id": "OptionsBot_04", "capital": 100000},
    {"id": "EnhancedOptionsBot_05", "capital": 100000},
]

for bot in bots:
    print(f"\n🤖 Testing {bot['id']}...")
    
    tracker = PerformanceTracker(
        allocated_capital=bot["capital"],
        bot_id=bot["id"]
    )
    
    reporter = EmailReporter(EMAIL_CONFIG)
    reporter.set_tracker(tracker)
    
    # Test 1: Simple email
    print("  Sending test email...")
    success = reporter.send_email(
        subject=f"🤖 Test Email - {bot['id']}",
        body=f"This is a test email from {bot['id']}\nTime: {time.ctime()}"
    )
    
    if success:
        print("  ✅ Test email sent!")
        
        # Test 2: Trade alert
        print("  Sending trade alert...")
        reporter.send_trade_alert(
            "TEST BUY",
            "AAPL",
            100,
            175.50,
            "Test trade alert"
        )
        
        # Test 3: Daily report
        print("  Sending daily report...")
        reporter.generate_daily_report(min_holding_days=1)
    else:
        print("  ❌ Email failed!")
    
    time.sleep(2)  # Delay between emails

print("\n" + "="*50)
print("✅ All email tests complete!")
print("Check your email inbox at thembajsph1@gmail.com")
