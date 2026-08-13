# setup_database.py
#!/usr/bin/env python3
"""
setup_database.py - Initialize the tracking database
"""
from bot_tracker import PerformanceTracker

print("🔧 Setting up tracking database...")

# Create trackers for each of your bots to initialize the database
bots = [
    {"id": "AlphaBot_01", "capital": 100000},
    {"id": "PatternBot_02", "capital": 100000},
    {"id": "KotegawaBot_03", "capital": 100000},
    {"id": "OptionsBot_04", "capital": 100000},
    {"id": "EnhancedOptionsBot_05", "capital": 100000},
]

for bot in bots:
    print(f"Creating tracker for {bot['id']}...")
    tracker = PerformanceTracker(
        allocated_capital=bot["capital"],
        bot_id=bot["id"]
    )
    # This automatically creates the tables
    tracker.record_equity_snapshot(bot["capital"], bot["capital"], 0)
    print(f"✅ {bot['id']} initialized")

print("\n✅ Database setup complete!")
print("Now run: python master_control.py")
