# email_scheduler.py
#!/usr/bin/env python3
"""
email_scheduler.py - Run this 24/7 to send daily reports
"""
import os
import time
import schedule
from datetime import datetime
from bot_tracker import PerformanceTracker, EmailReporter

# Bot configurations
BOTS = [
    {
        "bot_id": "AlphaBot_01",
        "capital": 100000,
        "min_holding_days": 1,
        "email_config": {
            "sender_email": "thembajsph1@gmail.com",
            "sender_password": "mrce ubhg fqga xzvv",
            "receiver_email": "thembajsph1@gmail.com",
            "smtp_server": "smtp.gmail.com",
            "smtp_port": 587
        }
    },
    # Add all 5 bots here...
]

def send_bot_report(bot_config):
    """Send daily report for a specific bot"""
    print(f"\n📧 Processing {bot_config['bot_id']}...")
    
    tracker = PerformanceTracker(
        allocated_capital=bot_config["capital"],
        bot_id=bot_config["bot_id"]
    )
    
    reporter = EmailReporter(bot_config["email_config"])
    reporter.set_tracker(tracker)
    
    # Check if already sent today
    today_str = datetime.now().date().isoformat()
    report_sent_file = f"report_sent_{bot_config['bot_id']}_{today_str}.txt"
    
    if os.path.exists(report_sent_file):
        print(f"  ⏩ Report already sent today for {bot_config['bot_id']}")
        return
    
    # Send report
    print(f"  📤 Sending daily report...")
    if reporter.generate_daily_report(min_holding_days=bot_config["min_holding_days"]):
        # Mark as sent
        with open(report_sent_file, 'w') as f:
            f.write(datetime.now().isoformat())
        print(f"  ✅ Report sent for {bot_config['bot_id']}")
    else:
        print(f"  ❌ Failed to send report for {bot_config['bot_id']}")

def schedule_all_reports():
    """Schedule reports for all bots"""
    
    # Schedule at 10:17 AM
    schedule.every().day.at("10:17").do(
        lambda: send_all_reports()
    )
    
    # Also schedule at 9:15 AM (optional)
    schedule.every().day.at("09:15").do(
        lambda: send_morning_update()
    )
    
    print("📅 Email Scheduler Started")
    print("✅ Reports scheduled at 10:17 AM daily")
    print("📧 Bots configured:", len(BOTS))
    print("\nPress Ctrl+C to stop\n")

def send_all_reports():
    """Send reports for all bots"""
    print(f"\n{'='*60}")
    print(f"📊 DAILY REPORT TIME: {datetime.now().strftime('%Y-%m-%d %H:%M')}")
    print('='*60)
    
    for bot in BOTS:
        try:
            send_bot_report(bot)
            time.sleep(2)  # Delay between bots
        except Exception as e:
            print(f"❌ Error sending report for {bot['bot_id']}: {e}")

def send_morning_update():
    """Send morning equity update"""
    print(f"\n🌅 Morning update: {datetime.now().strftime('%Y-%m-%d %H:%M')}")
    
    for bot in BOTS:
        try:
            tracker = PerformanceTracker(
                allocated_capital=bot["capital"],
                bot_id=bot["bot_id"]
            )
            
            reporter = EmailReporter(bot["email_config"])
            reporter.set_tracker(tracker)
            
            equity = tracker.get_current_equity()
            
            reporter.send_email(
                subject=f"🌅 Morning Update - {bot['bot_id']}",
                body=f"""Good morning!

🤖 {bot['bot_id']} Status:
💰 Current Equity: ${equity['total_equity']:,.2f}
💵 Cash Available: ${equity['cash_available']:,.2f}
📈 Open Positions: ${equity['open_positions_value']:,.2f}

Daily report will be sent at 10:17 AM.

Time: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}
"""
            )
            print(f"  ✅ Morning update sent for {bot['bot_id']}")
            
        except Exception as e:
            print(f"  ❌ Error sending morning update for {bot['bot_id']}: {e}")

def clean_old_report_files():
    """Clean up old report files (older than 7 days)"""
    import glob
    from datetime import datetime, timedelta
    
    cutoff_date = datetime.now() - timedelta(days=7)
    
    for file in glob.glob("report_sent_*.txt"):
        try:
            # Extract date from filename
            filename = os.path.basename(file)
            parts = filename.replace("report_sent_", "").replace(".txt", "").split("_")
            if len(parts) >= 2:
                date_str = parts[-1]  # Last part should be date
                file_date = datetime.strptime(date_str, "%Y-%m-%d")
                
                if file_date < cutoff_date:
                    os.remove(file)
                    print(f"🗑️  Cleaned up old report file: {filename}")
        except:
            pass

if __name__ == "__main__":
    # Clean old files on startup
    clean_old_report_files()
    
    # Schedule reports
    schedule_all_reports()
    
    # Send immediate test
    print("\n🧪 Sending test report now...")
    send_all_reports()
    
    # Run scheduler
    while True:
        try:
            schedule.run_pending()
            time.sleep(60)  # Check every minute
        except KeyboardInterrupt:
            print("\n👋 Stopping email scheduler...")
            break
        except Exception as e:
            print(f"⚠️ Scheduler error: {e}")
            time.sleep(60)
