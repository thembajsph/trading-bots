#!/usr/bin/env python3
"""
master_control.py - Control all bots
"""
import sqlite3
from datetime import datetime

def show_all_bots():
    """Show summary of all bots"""
    try:
        conn = sqlite3.connect("bot_performance.db")
        cursor = conn.cursor()
        
        print("="*60)
        print("🤖 MASTER BOT CONTROL PANEL")
        print("="*60)
        
        # Check if database has tables
        cursor.execute("SELECT name FROM sqlite_master WHERE type='table'")
        tables = cursor.fetchall()
        
        if not tables:
            print("❌ Database is empty! No tables found.")
            print("Run your bots first to create tables.")
            return
        
        print(f"✅ Found {len(tables)} tables in database")
        
        # Get all unique bot_ids from ALL tables
        all_bot_ids = set()
        
        # Check each table for bot_ids
        for table_info in tables:
            table_name = table_info[0]
            try:
                # Check if table has bot_id column
                cursor.execute(f"PRAGMA table_info({table_name})")
                columns = cursor.fetchall()
                column_names = [col[1] for col in columns]
                
                if 'bot_id' in column_names:
                    cursor.execute(f"SELECT DISTINCT bot_id FROM {table_name} WHERE bot_id IS NOT NULL")
                    bot_ids = cursor.fetchall()
                    for bot_id in bot_ids:
                        if bot_id[0]:  # Not empty
                            all_bot_ids.add(bot_id[0])
            except Exception as e:
                print(f"⚠️ Could not read {table_name}: {e}")
                continue
        
        if not all_bot_ids:
            print("\n📭 No bots found in database yet.")
            print("Run your bots with --test-email to initialize them.")
            return
        
        print(f"\n📊 Found {len(all_bot_ids)} bots:")
        print("-"*60)
        
        total_equity = 0
        total_trades = 0
        
        for bot_id in sorted(all_bot_ids):
            print(f"\n{bot_id}:")
            
            # Get latest equity
            try:
                cursor.execute('''
                    SELECT total_equity, timestamp 
                    FROM equity_history 
                    WHERE bot_id = ? 
                    ORDER BY timestamp DESC LIMIT 1
                ''', (bot_id,))
                equity_result = cursor.fetchone()
                
                if equity_result:
                    equity = equity_result[0]
                    last_update = equity_result[1]
                    print(f"  💰 Equity: ${equity:,.2f}")
                    print(f"  📅 Last Update: {last_update}")
                    total_equity += equity
                else:
                    print(f"  💰 Equity: No data")
            except:
                print(f"  💰 Equity: No equity table")
            
            # Get trade stats
            try:
                cursor.execute('''
                    SELECT COUNT(*),
                           SUM(CASE WHEN pnl > 0 THEN 1 ELSE 0 END),
                           AVG(pnl)
                    FROM trades 
                    WHERE bot_id = ? AND status = "CLOSED"
                ''', (bot_id,))
                stats = cursor.fetchone()
                
                if stats and stats[0]:
                    trades = stats[0]
                    wins = stats[1] or 0
                    avg_pnl = stats[2] or 0
                    win_rate = (wins / trades * 100) if trades > 0 else 0
                    
                    print(f"  📈 Trades: {trades}")
                    print(f"  🎯 Win Rate: {win_rate:.1f}%")
                    print(f"  📊 Avg P&L: ${avg_pnl:,.2f}")
                    total_trades += trades
                else:
                    print(f"  📈 Trades: 0 (no closed trades yet)")
            except:
                print(f"  📈 Trades: No trade table")
            
            print("-"*40)
        
        print(f"\n{'='*60}")
        print(f"📈 TOTAL: {len(all_bot_ids)} bots")
        print(f"💰 Total Equity: ${total_equity:,.2f}")
        print(f"📊 Total Trades: {total_trades}")
        print(f"📁 Database: bot_performance.db")
        
        conn.close()
        
    except Exception as e:
        print(f"❌ Error: {e}")
        import traceback
        traceback.print_exc()

def check_database_health():
    """Check database health"""
    print("\n🔍 DATABASE HEALTH CHECK")
    print("-"*40)
    
    try:
        conn = sqlite3.connect("bot_performance.db")
        cursor = conn.cursor()
        
        # List all tables
        cursor.execute("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")
        tables = cursor.fetchall()
        
        print(f"Tables found: {len(tables)}")
        for table in tables:
            table_name = table[0]
            
            # Count rows
            cursor.execute(f"SELECT COUNT(*) FROM {table_name}")
            count = cursor.fetchone()[0]
            
            # Get columns
            cursor.execute(f"PRAGMA table_info({table_name})")
            columns = [col[1] for col in cursor.fetchall()]
            
            print(f"\n  📋 {table_name}:")
            print(f"     Rows: {count}")
            print(f"     Columns: {', '.join(columns)}")
        
        conn.close()
        return True
        
    except Exception as e:
        print(f"❌ Database error: {e}")
        return False

if __name__ == "__main__":
    show_all_bots()
    check_database_health()
