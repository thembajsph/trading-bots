# verify_setup.py
#!/usr/bin/env python3
"""
Verify all 5 bots are properly set up
"""
from bot_tracker import PerformanceTracker

print("🔍 VERIFYING BOT SETUP")
print("="*50)

bots = [
    "AlphaBot_01",
    "PatternBot_02", 
    "KotegawaBot_03",
    "OptionsBot_04",
    "EnhancedOptionsBot_05"
]

for bot_id in bots:
    print(f"\n🤖 {bot_id}:")
    
    tracker = PerformanceTracker(bot_id=bot_id)
    
    # Check equity
    equity = tracker.get_current_equity()
    print(f"  💰 Equity: ${equity['total_equity']:,.2f}")
    
    # Check returns
    returns = tracker.get_returns()
    print(f"  📈 Returns: Daily {returns['daily']:+.2f}%, Weekly {returns['weekly']:+.2f}%")
    
    # Check trade stats
    stats = tracker.get_trade_statistics()
    print(f"  📊 Trades: {stats['total_trades']}, Win Rate: {stats['win_rate']:.1f}%")
    
    # Record a test trade
    print(f"  🧪 Recording test trade...")
    tracker.record_trade_entry("TEST", 100.0, 10, "LONG")
    tracker.record_trade_exit("TEST", 105.0)
    print(f"  ✅ Test trade recorded")

print("\n" + "="*50)
print("✅ ALL BOTS VERIFIED!")
print("\n🎯 Next steps:")
print("1. Run your trading bots normally")
print("2. Check emails for trade alerts")
print("3. Check master_control.py for performance")
print("4. Daily reports will send at 10:17 AM")
