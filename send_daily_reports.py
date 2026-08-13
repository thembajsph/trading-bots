# send_daily_reports.py
#!/usr/bin/env python3
"""
Run this script daily at 10:17 AM using cron
"""
import os
import sys
from datetime import datetime
from bot_tracker import PerformanceTracker, EmailReporter

# Add all your bots here
BOTS = [
    {"id": "AlphaBot_01", "capital": 100000},
    {"id": "PatternBot_02", "capital": 100000},
    {"id": "KotegawaBot_03", "capital": 100000},
    {"id": "OptionsBot_04", "capital": 100000},
    {"id": "EnhancedOptionsBot_05", "capital": 100000},
]

EMAIL_CONFIG = {
    "sender_email": "thembajsph1@gmail.com",
    "sender_password": "mrce ubhg fqga xzvv",
    "receiver_email": "thembajsph1@gmail.com",
    "smtp_server": "smtp.gmail.com",
    "smtp_port": 587
}

print(f"📧 DAILY REPORTS - {datetime.now().strftime('%Y-%m-%d %H:%M')}")
print("="*60)

for bot in BOTS:
    print(f"\n🤖 {bot['id']}:")
    
    # Check if already sent today
    today_str = datetime.now().date().isoformat()
    report_sent_file = f"report_sent_{bot['id']}_{today_str}.txt"
    
    if os.path.exists(report_sent_file):
        print(f"  ⏩ Report already sent today")
        continue
    
    try:
        tracker = PerformanceTracker(
            allocated_capital=bot["capital"],
            bot_id=bot["id"]
        )
        
        reporter = EmailReporter(EMAIL_CONFIG)
        reporter.set_tracker(tracker)
        
        print(f"  📤 Sending report...")
        if reporter.generate_daily_report(min_holding_days=1):
            # Mark as sent
            with open(report_sent_file, 'w') as f:
                f.write(datetime.now().isoformat())
            print(f"  ✅ Report sent!")
        else:
            print(f"  ❌ Failed to send report")
            
    except Exception as e:
        print(f"  ❌ Error: {e}")

print(f"\n{'='*60}")
print("✅ All reports processed!")
