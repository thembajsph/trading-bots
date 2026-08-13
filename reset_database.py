# reset_database.py
#!/usr/bin/env python3
"""
reset_database.py - Reset database with correct schema
"""
import os
import sqlite3

print("🗑️  Resetting database...")

db_file = "bot_performance.db"
if os.path.exists(db_file):
    # Backup old database
    backup_file = f"bot_performance_backup_{os.path.getsize(db_file)}.db"
    os.rename(db_file, backup_file)
    print(f"📁 Backed up old database to {backup_file}")

# Create new database with correct schema
conn = sqlite3.connect(db_file)
cursor = conn.cursor()

print("🔧 Creating tables with correct schema...")

# Create trades table WITH bot_id
cursor.execute('''
    CREATE TABLE trades (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        bot_id TEXT NOT NULL,
        symbol TEXT NOT NULL,
        entry_date TIMESTAMP NOT NULL,
        exit_date TIMESTAMP,
        entry_price REAL NOT NULL,
        exit_price REAL,
        quantity INTEGER NOT NULL,
        side TEXT NOT NULL,
        pnl REAL,
        pnl_percent REAL,
        holding_days INTEGER,
        status TEXT NOT NULL
    )
''')

# Create daily_stats table
cursor.execute('''
    CREATE TABLE daily_stats (
        bot_id TEXT NOT NULL,
        date DATE NOT NULL,
        starting_equity REAL NOT NULL,
        ending_equity REAL NOT NULL,
        daily_return REAL,
        cash_available REAL,
        open_positions_value REAL,
        trades_count INTEGER,
        wins_count INTEGER,
        PRIMARY KEY (bot_id, date)
    )
''')

# Create equity_history table
cursor.execute('''
    CREATE TABLE equity_history (
        bot_id TEXT NOT NULL,
        timestamp TIMESTAMP NOT NULL,
        total_equity REAL NOT NULL,
        cash_available REAL NOT NULL,
        open_positions_value REAL NOT NULL,
        PRIMARY KEY (bot_id, timestamp)
    )
''')

conn.commit()
conn.close()

print("✅ Database reset with correct schema!")
print("Now run: python setup_database.py")
