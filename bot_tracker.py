#!/usr/bin/env python3
"""
bot_tracker.py - Shared email and performance tracking module
For use with multiple trading bots
"""

import os
import smtplib
import sqlite3
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from datetime import datetime, timedelta
from contextlib import contextmanager

# ==================== DEFAULT CONFIG ====================
DEFAULT_CONFIG = {
    "sender_email": "thembajsph1@gmail.com",
    "sender_password": "mrce ubhg fqga xzvv",
    "receiver_email": "thembajsph1@gmail.com",
    "smtp_server": "smtp.gmail.com",
    "smtp_port": 587,
    "bot_id": "GenericBot_01",  # FIXED: Just a string, not a variable
    "allocated_capital": 100000.00
}

DEFAULT_MIN_HOLDING_DAYS = 1
DEFAULT_REPORT_TIME = "10:17"

# ==================== PERFORMANCE TRACKER ====================
class PerformanceTracker:
    def __init__(self, allocated_capital=100000.00, db_file="bot_performance.db", bot_id="UnknownBot"):
        self.allocated_capital = allocated_capital
        self.db_file = db_file
        self.bot_id = bot_id
        self.init_database()
        
    def init_database(self):
        """Initialize SQLite database for performance tracking"""
        with self.db_connection() as conn:
            cursor = conn.cursor()
            
            # Create trades table with bot_id
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS trades (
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
            
            # Create daily_stats table with bot_id
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS daily_stats (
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
            
            # Create equity_history table with bot_id
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS equity_history (
                    bot_id TEXT NOT NULL,
                    timestamp TIMESTAMP NOT NULL,
                    total_equity REAL NOT NULL,
                    cash_available REAL NOT NULL,
                    open_positions_value REAL NOT NULL,
                    PRIMARY KEY (bot_id, timestamp)
                )
            ''')
            
            conn.commit()
    
    @contextmanager
    def db_connection(self):
        """Context manager for database connections"""
        conn = sqlite3.connect(self.db_file)
        try:
            yield conn
        finally:
            conn.close()
    
    def record_trade_entry(self, symbol, entry_price, quantity, side="SHORT"):
        """Record a new trade entry"""
        with self.db_connection() as conn:
            cursor = conn.cursor()
            cursor.execute('''
                INSERT INTO trades (bot_id, symbol, entry_date, entry_price, quantity, side, status)
                VALUES (?, ?, ?, ?, ?, ?, ?)
            ''', (self.bot_id, symbol, datetime.now(), entry_price, quantity, side, "OPEN"))
            conn.commit()
            return cursor.lastrowid
    
    def record_trade_exit(self, symbol, exit_price, exit_date=None):
        """Record trade exit and calculate P&L"""
        if exit_date is None:
            exit_date = datetime.now()
        
        with self.db_connection() as conn:
            cursor = conn.cursor()
            
            # Get the most recent open trade for this symbol and bot
            cursor.execute('''
                SELECT id, entry_date, entry_price, quantity, side FROM trades 
                WHERE bot_id = ? AND symbol = ? AND status = 'OPEN' 
                ORDER BY entry_date DESC LIMIT 1
            ''', (self.bot_id, symbol))
            
            trade = cursor.fetchone()
            if not trade:
                return None
            
            trade_id, entry_date, entry_price, quantity, side = trade
            
            # Calculate P&L
            if side == "SHORT":
                pnl = (entry_price - exit_price) * quantity
                pnl_percent = ((entry_price - exit_price) / entry_price) * 100
            else:  # LONG
                pnl = (exit_price - entry_price) * quantity
                pnl_percent = ((exit_price - entry_price) / entry_price) * 100
            
            # Calculate holding days
            if isinstance(entry_date, str):
                entry_date = datetime.fromisoformat(entry_date)
            holding_days = (exit_date - entry_date).days
            
            # Update trade record
            cursor.execute('''
                UPDATE trades 
                SET exit_date = ?, exit_price = ?, pnl = ?, pnl_percent = ?, 
                    holding_days = ?, status = 'CLOSED'
                WHERE id = ?
            ''', (exit_date, exit_price, pnl, pnl_percent, holding_days, trade_id))
            
            conn.commit()
            
            return {
                "bot_id": self.bot_id,
                "symbol": symbol,
                "entry_price": entry_price,
                "exit_price": exit_price,
                "quantity": quantity,
                "pnl": pnl,
                "pnl_percent": pnl_percent,
                "holding_days": holding_days,
                "side": side
            }
    
    def record_equity_snapshot(self, total_equity, cash_available, open_positions_value):
        """Record an equity snapshot"""
        with self.db_connection() as conn:
            cursor = conn.cursor()
            cursor.execute('''
                INSERT OR REPLACE INTO equity_history (bot_id, timestamp, total_equity, cash_available, open_positions_value)
                VALUES (?, ?, ?, ?, ?)
            ''', (self.bot_id, datetime.now(), total_equity, cash_available, open_positions_value))
            conn.commit()
    
    def record_daily_stat(self, date, starting_equity, ending_equity, cash_available, open_positions_value, trades_count, wins_count):
        """Record daily statistics"""
        daily_return = ((ending_equity - starting_equity) / starting_equity) * 100 if starting_equity > 0 else 0
        
        with self.db_connection() as conn:
            cursor = conn.cursor()
            cursor.execute('''
                INSERT OR REPLACE INTO daily_stats 
                (bot_id, date, starting_equity, ending_equity, daily_return, cash_available, open_positions_value, trades_count, wins_count)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ''', (self.bot_id, date, starting_equity, ending_equity, daily_return, cash_available, open_positions_value, trades_count, wins_count))
            conn.commit()
    
    def get_trade_statistics(self, days_back=30):
        """Get trade statistics for the specified period"""
        cutoff_date = datetime.now() - timedelta(days=days_back)
        
        with self.db_connection() as conn:
            cursor = conn.cursor()
            
            # Get closed trades in period for this bot
            cursor.execute('''
                SELECT COUNT(*) as total_trades,
                       SUM(CASE WHEN pnl > 0 THEN 1 ELSE 0 END) as winning_trades,
                       AVG(pnl) as avg_pnl,
                       AVG(pnl_percent) as avg_pnl_percent,
                       AVG(holding_days) as avg_hold_days
                FROM trades 
                WHERE bot_id = ? AND exit_date >= ? AND status = 'CLOSED'
            ''', (self.bot_id, cutoff_date))
            
            stats = cursor.fetchone()
            
            if stats and stats[0] > 0:
                total_trades, winning_trades, avg_pnl, avg_pnl_percent, avg_hold_days = stats
                win_rate = (winning_trades / total_trades) * 100 if total_trades > 0 else 0
            else:
                total_trades = winning_trades = win_rate = avg_pnl = avg_pnl_percent = avg_hold_days = 0
            
            return {
                "bot_id": self.bot_id,
                "total_trades": total_trades,
                "winning_trades": winning_trades,
                "win_rate": win_rate,
                "avg_pnl": avg_pnl or 0,
                "avg_pnl_percent": avg_pnl_percent or 0,
                "avg_hold_days": avg_hold_days or 0
            }
    
    def get_returns(self):
        """Calculate daily, weekly, monthly, and yearly returns"""
        today = datetime.now().date()
        
        with self.db_connection() as conn:
            cursor = conn.cursor()
            
            # Get starting equity (allocated capital if first day)
            cursor.execute('SELECT MIN(date) FROM daily_stats WHERE bot_id = ?', (self.bot_id,))
            first_date = cursor.fetchone()[0]
            
            if not first_date:
                # No history yet, use allocated capital
                return {
                    "bot_id": self.bot_id,
                    "daily": 0,
                    "weekly": 0,
                    "monthly": 0,
                    "yearly": 0
                }
            
            # Daily return (from yesterday)
            yesterday = (datetime.now() - timedelta(days=1)).date()
            cursor.execute('SELECT daily_return FROM daily_stats WHERE bot_id = ? AND date = ?', (self.bot_id, yesterday))
            daily_result = cursor.fetchone()
            daily_return = daily_result[0] if daily_result else 0
            
            # Weekly return (last 7 days)
            week_ago = today - timedelta(days=7)
            cursor.execute('''
                SELECT 
                    (SELECT ending_equity FROM daily_stats WHERE bot_id = ? AND date = ?) as start_equity,
                    (SELECT ending_equity FROM daily_stats WHERE bot_id = ? AND date = ?) as end_equity
            ''', (self.bot_id, week_ago, self.bot_id, today))
            
            weekly_result = cursor.fetchone()
            if weekly_result and weekly_result[0] and weekly_result[1]:
                weekly_return = ((weekly_result[1] - weekly_result[0]) / weekly_result[0]) * 100
            else:
                weekly_return = 0
            
            # Monthly return (last 30 days)
            month_ago = today - timedelta(days=30)
            cursor.execute('''
                SELECT 
                    (SELECT ending_equity FROM daily_stats WHERE bot_id = ? AND date = ?) as start_equity,
                    (SELECT ending_equity FROM daily_stats WHERE bot_id = ? AND date = ?) as end_equity
            ''', (self.bot_id, month_ago, self.bot_id, today))
            
            monthly_result = cursor.fetchone()
            if monthly_result and monthly_result[0] and monthly_result[1]:
                monthly_return = ((monthly_result[1] - monthly_result[0]) / monthly_result[0]) * 100
            else:
                monthly_return = 0
            
            # Yearly return (last 365 days)
            year_ago = today - timedelta(days=365)
            cursor.execute('''
                SELECT 
                    (SELECT ending_equity FROM daily_stats WHERE bot_id = ? AND date = ?) as start_equity,
                    (SELECT ending_equity FROM daily_stats WHERE bot_id = ? AND date = ?) as end_equity
            ''', (self.bot_id, year_ago, self.bot_id, today))
            
            yearly_result = cursor.fetchone()
            if yearly_result and yearly_result[0] and yearly_result[1]:
                yearly_return = ((yearly_result[1] - yearly_result[0]) / yearly_result[0]) * 100
            else:
                yearly_return = 0
            
            return {
                "bot_id": self.bot_id,
                "daily": daily_return,
                "weekly": weekly_return,
                "monthly": monthly_return,
                "yearly": yearly_return
            }
    
    def get_current_equity(self):
        """Get current equity information"""
        with self.db_connection() as conn:
            cursor = conn.cursor()
            
            # Get latest equity snapshot for this bot
            cursor.execute('''
                SELECT total_equity, cash_available, open_positions_value 
                FROM equity_history 
                WHERE bot_id = ?
                ORDER BY timestamp DESC LIMIT 1
            ''', (self.bot_id,))
            
            result = cursor.fetchone()
            if result:
                total_equity, cash_available, open_positions_value = result
            else:
                # No history yet, use allocated capital
                total_equity = self.allocated_capital
                cash_available = self.allocated_capital
                open_positions_value = 0
            
            return {
                "bot_id": self.bot_id,
                "total_equity": total_equity,
                "cash_available": cash_available,
                "open_positions_value": open_positions_value
            }
    
    def reset_totals(self, archive=True):
        """Reset all totals for this bot (archives current data)"""
        if archive and os.path.exists(self.db_file):
            reset_time = datetime.now().strftime("%Y%m%d_%H%M%S")
            archive_file = f"performance_archive_{self.bot_id}_{reset_time}.db"
            
            # Copy current database entries for this bot to archive
            with self.db_connection() as conn:
                cursor = conn.cursor()
                
                # Archive trades
                cursor.execute('SELECT * FROM trades WHERE bot_id = ?', (self.bot_id,))
                trades = cursor.fetchall()
                
                # Archive daily stats
                cursor.execute('SELECT * FROM daily_stats WHERE bot_id = ?', (self.bot_id,))
                daily_stats = cursor.fetchall()
                
                # Archive equity history
                cursor.execute('SELECT * FROM equity_history WHERE bot_id = ?', (self.bot_id,))
                equity_history = cursor.fetchall()
                
                if trades or daily_stats or equity_history:
                    # Create archive database
                    archive_conn = sqlite3.connect(archive_file)
                    archive_cursor = archive_conn.cursor()
                    
                    # Create same tables
                    archive_cursor.execute('''
                        CREATE TABLE trades (
                            id INTEGER, bot_id TEXT, symbol TEXT, entry_date TIMESTAMP,
                            exit_date TIMESTAMP, entry_price REAL, exit_price REAL,
                            quantity INTEGER, side TEXT, pnl REAL, pnl_percent REAL,
                            holding_days INTEGER, status TEXT
                        )
                    ''')
                    
                    archive_cursor.execute('''
                        CREATE TABLE daily_stats (
                            bot_id TEXT, date DATE, starting_equity REAL, ending_equity REAL,
                            daily_return REAL, cash_available REAL, open_positions_value REAL,
                            trades_count INTEGER, wins_count INTEGER
                        )
                    ''')
                    
                    archive_cursor.execute('''
                        CREATE TABLE equity_history (
                            bot_id TEXT, timestamp TIMESTAMP, total_equity REAL,
                            cash_available REAL, open_positions_value REAL
                        )
                    ''')
                    
                    # Insert archived data
                    if trades:
                        archive_cursor.executemany('INSERT INTO trades VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)', trades)
                    
                    if daily_stats:
                        archive_cursor.executemany('INSERT INTO daily_stats VALUES (?,?,?,?,?,?,?,?,?)', daily_stats)
                    
                    if equity_history:
                        archive_cursor.executemany('INSERT INTO equity_history VALUES (?,?,?,?,?)', equity_history)
                    
                    archive_conn.commit()
                    archive_conn.close()
                    
                    print(f"📁 Archived performance data for {self.bot_id} to {archive_file}")
            
            # Delete this bot's data from main database
            with self.db_connection() as conn:
                cursor = conn.cursor()
                cursor.execute('DELETE FROM trades WHERE bot_id = ?', (self.bot_id,))
                cursor.execute('DELETE FROM daily_stats WHERE bot_id = ?', (self.bot_id,))
                cursor.execute('DELETE FROM equity_history WHERE bot_id = ?', (self.bot_id,))
                conn.commit()
        else:
            # Just delete without archiving
            with self.db_connection() as conn:
                cursor = conn.cursor()
                cursor.execute('DELETE FROM trades WHERE bot_id = ?', (self.bot_id,))
                cursor.execute('DELETE FROM daily_stats WHERE bot_id = ?', (self.bot_id,))
                cursor.execute('DELETE FROM equity_history WHERE bot_id = ?', (self.bot_id,))
                conn.commit()
        
        # Record initial equity snapshot
        self.record_equity_snapshot(
            self.allocated_capital,
            self.allocated_capital,
            0
        )
        
        print(f"✅ Performance totals reset for {self.bot_id}. Starting with ${self.allocated_capital:,.2f} allocated capital")
        return True
    
    def get_all_bots_summary(self):
        """Get summary of all bots in the database"""
        with self.db_connection() as conn:
            cursor = conn.cursor()
            
            # Check if tables exist first
            cursor.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='trades'")
            if not cursor.fetchone():
                return []  # No tables yet
            
            cursor.execute('''
                SELECT DISTINCT bot_id FROM trades 
                UNION 
                SELECT DISTINCT bot_id FROM daily_stats
                UNION
                SELECT DISTINCT bot_id FROM equity_history
            ''')
            
            bot_ids = [row[0] for row in cursor.fetchall() if row[0]]
            
            summary = []
            for bot_id in bot_ids:
                # Get latest equity for each bot
                cursor.execute('''
                    SELECT total_equity, timestamp 
                    FROM equity_history 
                    WHERE bot_id = ? 
                    ORDER BY timestamp DESC LIMIT 1
                ''', (bot_id,))
                
                equity_result = cursor.fetchone()
                total_equity = equity_result[0] if equity_result else 0
                
                # Get total trades for this bot
                cursor.execute('SELECT COUNT(*) FROM trades WHERE bot_id = ? AND status = "CLOSED"', (bot_id,))
                total_trades = cursor.fetchone()[0] or 0
                
                # Get winning trades
                cursor.execute('SELECT COUNT(*) FROM trades WHERE bot_id = ? AND pnl > 0 AND status = "CLOSED"', (bot_id,))
                winning_trades = cursor.fetchone()[0] or 0
                
                win_rate = (winning_trades / total_trades * 100) if total_trades > 0 else 0
                
                summary.append({
                    "bot_id": bot_id,
                    "total_equity": total_equity,
                    "total_trades": total_trades,
                    "win_rate": win_rate,
                    "last_update": equity_result[1] if equity_result else "Never"
                })
            
            return summary
        
        
        
        
        
        
        
    def get_all_bots_summary(self):
        """Get summary of all bots in the database"""
        with self.db_connection() as conn:
            cursor = conn.cursor()
        
            # Check if ANY tables exist first
            cursor.execute("SELECT name FROM sqlite_master WHERE type='table'")
            tables = cursor.fetchall()
        
            if not tables:
                return []  # No tables yet
        
            # Check which tables exist
            existing_tables = [table[0] for table in tables]
        
            bot_ids = set()
        
            # Check each table that exists
            if 'trades' in existing_tables:
                try:
                    cursor.execute("SELECT DISTINCT bot_id FROM trades WHERE bot_id IS NOT NULL")
                    for row in cursor.fetchall():
                        if row[0]:
                            bot_ids.add(row[0])
                except:
                    pass
        
            if 'daily_stats' in existing_tables:
                try:
                    cursor.execute("SELECT DISTINCT bot_id FROM daily_stats WHERE bot_id IS NOT NULL")
                    for row in cursor.fetchall():
                        if row[0]:
                            bot_ids.add(row[0])
                except:
                    pass
        
            if 'equity_history' in existing_tables:
                try:
                    cursor.execute("SELECT DISTINCT bot_id FROM equity_history WHERE bot_id IS NOT NULL")
                    for row in cursor.fetchall():
                        if row[0]:
                            bot_ids.add(row[0])
                except:
                    pass
        
            if not bot_ids:
                return []  # No bot data yet
        
            summary = []
            for bot_id in sorted(bot_ids):
                # Get latest equity for each bot
                total_equity = 0
                last_update = "Never"
            
                if 'equity_history' in existing_tables:
                    try:
                        cursor.execute('''
                            SELECT total_equity, timestamp 
                            FROM equity_history 
                            WHERE bot_id = ? 
                            ORDER BY timestamp DESC LIMIT 1
                        ''', (bot_id,))
                    
                        equity_result = cursor.fetchone()
                        if equity_result:
                            total_equity = equity_result[0] or 0
                            last_update = equity_result[1] or "Never"
                    except:
                        pass
            
                # Get total trades for this bot
                total_trades = 0
                winning_trades = 0
            
                if 'trades' in existing_tables:
                    try:
                        cursor.execute('SELECT COUNT(*) FROM trades WHERE bot_id = ? AND status = "CLOSED"', (bot_id,))
                        total_trades_result = cursor.fetchone()
                        total_trades = total_trades_result[0] if total_trades_result else 0
                    
                        cursor.execute('SELECT COUNT(*) FROM trades WHERE bot_id = ? AND pnl > 0 AND status = "CLOSED"', (bot_id,))
                        winning_trades_result = cursor.fetchone()
                        winning_trades = winning_trades_result[0] if winning_trades_result else 0
                    except:
                        pass
            
                win_rate = (winning_trades / total_trades * 100) if total_trades > 0 else 0
            
                summary.append({
                    "bot_id": bot_id,
                    "total_equity": total_equity,
                    "total_trades": total_trades,
                    "win_rate": win_rate,
                    "last_update": last_update
                })
        
            return summary
            

            

# ==================== EMAIL REPORTER ====================
class EmailReporter:
    def __init__(self, config=None):
        self.config = config or DEFAULT_CONFIG.copy()
        self.tracker = None  # Will be set by bot
    
    def set_tracker(self, tracker):
        """Set the performance tracker for this reporter"""
        self.tracker = tracker
        if self.tracker:
            # Update bot_id in config if not set
            if "bot_id" not in self.config or self.config["bot_id"] == DEFAULT_CONFIG["bot_id"]:
                self.config["bot_id"] = self.tracker.bot_id
    
    def send_email(self, subject, body, html_body=None):
        """Send email with the given subject and body"""
        try:
            msg = MIMEMultipart('alternative')
            msg['Subject'] = subject
            msg['From'] = self.config["sender_email"]
            msg['To'] = self.config["receiver_email"]
            
            # Attach both plain text and HTML versions
            part1 = MIMEText(body, 'plain')
            msg.attach(part1)
            
            if html_body:
                part2 = MIMEText(html_body, 'html')
                msg.attach(part2)
            
            # Connect to SMTP server and send
            server = smtplib.SMTP(self.config["smtp_server"], self.config["smtp_port"])
            server.starttls()
            server.login(self.config["sender_email"], self.config["sender_password"])
            server.send_message(msg)
            server.quit()
            
            print(f"✅ Email sent: {subject}")
            return True
            
        except Exception as e:
            print(f"❌ Failed to send email: {e}")
            return False
    
    def generate_daily_report(self, min_holding_days=DEFAULT_MIN_HOLDING_DAYS):
        """Generate and send daily performance report"""
        if not self.tracker:
            print("❌ No performance tracker set for email reporter")
            return False
            
        # Get current equity
        equity = self.tracker.get_current_equity()
        
        # Get returns
        returns = self.tracker.get_returns()
        
        # Get trade statistics
        stats = self.tracker.get_trade_statistics(days_back=30)
        
        # Generate report
        subject = f"📊 Daily Report - {self.tracker.bot_id} - {datetime.now().strftime('%Y-%m-%d')}"
        
        # Plain text version
        body = f"""
Bot ID: {self.tracker.bot_id}
Allocated Capital: ${self.tracker.allocated_capital:,.2f}

📊 Returns (Based on Allocated Capital)

Daily Return:     {returns['daily']:+.2f}%
Weekly Return:    {returns['weekly']:+.2f}%
Monthly Return:   {returns['monthly']:+.2f}%
Yearly Return:    {returns['yearly']:+.2f}%

💰 Equity
Start Capital:    ${self.tracker.allocated_capital:,.2f}
Current Equity:  ${equity['total_equity']:,.2f}
Cash Available:  ${equity['cash_available']:,.2f}
Open Positions:  ${equity['open_positions_value']:,.2f}

📈 Trade Stats
Trades Closed:   {int(stats['total_trades'])}
Win Rate:        {stats['win_rate']:.1f}%
Avg Hold (days): {stats['avg_hold_days']:.1f}
Min Hold Rule:   {min_holding_days} Day {'(ENFORCED)' if min_holding_days > 0 else '(DISABLED)'}

📌 Notes
- All returns include open positions (mark-to-market)
- No same-day exits allowed
- Report generated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}
"""
        
        # HTML version
        html_body = f"""
<html>
<body style="font-family: Arial, sans-serif; line-height: 1.6; color: #333;">
    <h2>🤖 Bot ID: {self.tracker.bot_id}</h2>
    <h3>Allocated Capital: ${self.tracker.allocated_capital:,.2f}</h3>
    
    <div style="background: #f5f5f5; padding: 15px; border-radius: 5px; margin: 20px 0;">
        <h3>📊 Returns (Based on Allocated Capital)</h3>
        <table style="width: 100%; border-collapse: collapse;">
            <tr>
                <td style="padding: 8px; border-bottom: 1px solid #ddd;">Daily Return:</td>
                <td style="padding: 8px; border-bottom: 1px solid #ddd; text-align: right; font-weight: bold; color: {'#2ecc71' if returns['daily'] >= 0 else '#e74c3c'}">
                    {returns['daily']:+.2f}%
                </td>
            </tr>
            <tr>
                <td style="padding: 8px; border-bottom: 1px solid #ddd;">Weekly Return:</td>
                <td style="padding: 8px; border-bottom: 1px solid #ddd; text-align: right; font-weight: bold; color: {'#2ecc71' if returns['weekly'] >= 0 else '#e74c3c'}">
                    {returns['weekly']:+.2f}%
                </td>
            </tr>
            <tr>
                <td style="padding: 8px; border-bottom: 1px solid #ddd;">Monthly Return:</td>
                <td style="padding: 8px; border-bottom: 1px solid #ddd; text-align: right; font-weight: bold; color: {'#2ecc71' if returns['monthly'] >= 0 else '#e74c3c'}">
                    {returns['monthly']:+.2f}%
                </td>
            </tr>
            <tr>
                <td style="padding: 8px;">Yearly Return:</td>
                <td style="padding: 8px; text-align: right; font-weight: bold; color: {'#2ecc71' if returns['yearly'] >= 0 else '#e74c3c'}">
                    {returns['yearly']:+.2f}%
                </td>
            </tr>
        </table>
    </div>
    
    <div style="background: #e8f4fc; padding: 15px; border-radius: 5px; margin: 20px 0;">
        <h3>💰 Equity</h3>
        <table style="width: 100%; border-collapse: collapse;">
            <tr>
                <td style="padding: 8px; border-bottom: 1px solid #ddd;">Start Capital:</td>
                <td style="padding: 8px; border-bottom: 1px solid #ddd; text-align: right;">
                    ${self.tracker.allocated_capital:,.2f}
                </td>
            </tr>
            <tr>
                <td style="padding: 8px; border-bottom: 1px solid #ddd;">Current Equity:</td>
                <td style="padding: 8px; border-bottom: 1px solid #ddd; text-align: right; font-weight: bold;">
                    ${equity['total_equity']:,.2f}
                </td>
            </tr>
            <tr>
                <td style="padding: 8px; border-bottom: 1px solid #ddd;">Cash Available:</td>
                <td style="padding: 8px; border-bottom: 1px solid #ddd; text-align: right;">
                    ${equity['cash_available']:,.2f}
                </td>
            </tr>
            <tr>
                <td style="padding: 8px;">Open Positions:</td>
                <td style="padding: 8px; text-align: right;">
                    ${equity['open_positions_value']:,.2f}
                </td>
            </tr>
        </table>
    </div>
    
    <div style="background: #f0f7f0; padding: 15px; border-radius: 5px; margin: 20px 0;">
        <h3>📈 Trade Stats (Last 30 Days)</h3>
        <table style="width: 100%; border-collapse: collapse;">
            <tr>
                <td style="padding: 8px; border-bottom: 1px solid #ddd;">Trades Closed:</td>
                <td style="padding: 8px; border-bottom: 1px solid #ddd; text-align: right;">
                    {int(stats['total_trades'])}
                </td>
            </tr>
            <tr>
                <td style="padding: 8px; border-bottom: 1px solid #ddd;">Win Rate:</td>
                <td style="padding: 8px; border-bottom: 1px solid #ddd; text-align: right; font-weight: bold; color: {'#2ecc71' if stats['win_rate'] >= 50 else '#e74c3c'}">
                    {stats['win_rate']:.1f}%
                </td>
            </tr>
            <tr>
                <td style="padding: 8px; border-bottom: 1px solid #ddd;">Avg Hold (days):</td>
                <td style="padding: 8px; border-bottom: 1px solid #ddd; text-align: right;">
                    {stats['avg_hold_days']:.1f}
                </td>
            </tr>
            <tr>
                <td style="padding: 8px;">Min Hold Rule:</td>
                <td style="padding: 8px; text-align: right;">
                    {min_holding_days} Day {'(ENFORCED)' if min_holding_days > 0 else '(DISABLED)'}
                </td>
            </tr>
        </table>
    </div>
    
    <div style="margin-top: 20px; padding: 10px; background: #fff8e1; border-left: 4px solid #ffc107;">
        <p><strong>📌 Notes</strong></p>
        <ul style="margin-top: 5px;">
            <li>All returns include open positions (mark-to-market)</li>
            <li>No same-day exits allowed</li>
            <li>Min holding period: {min_holding_days} day(s)</li>
            <li>Report generated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}</li>
        </ul>
    </div>
</body>
</html>
"""
        
        # Send email
        return self.send_email(subject, body, html_body)
    
    def send_trade_alert(self, action, symbol, quantity, price, note=""):
        """Send trade alert email"""
        if not self.tracker:
            print("❌ No performance tracker set for email reporter")
            return False
            
        subject = f"🚨 Trade Alert - {self.tracker.bot_id} - {action} {symbol}"
        
        equity = self.tracker.get_current_equity()
        
        body = f"""
🤖 {self.tracker.bot_id} Trade Alert

Action: {action}
Symbol: {symbol}
Quantity: {quantity}
Price: ${price:.2f}
Time: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}

Note: {note}

Current Equity: ${equity['total_equity']:,.2f}
Cash Available: ${equity['cash_available']:,.2f}
Open Positions: ${equity['open_positions_value']:,.2f}
"""
        
        return self.send_email(subject, body)

# ==================== UTILITY FUNCTIONS ====================
def check_and_send_daily_report(tracker, email_reporter, report_time=DEFAULT_REPORT_TIME, min_holding_days=DEFAULT_MIN_HOLDING_DAYS):
    """Check if it's time to send the daily report and send if needed"""
    from datetime import time as dt_time
    
    now = datetime.now()
    current_time = now.time()
    report_hour, report_minute = map(int, report_time.split(':'))
    
    # Create time object for report time
    target_time = dt_time(hour=report_hour, minute=report_minute)
    
    # Check if it's report time (±2 minutes to avoid missing due to timing)
    time_diff = abs((current_time.hour * 60 + current_time.minute) - 
                   (target_time.hour * 60 + target_time.minute))
    
    if time_diff <= 2:
        today_str = now.date().isoformat()
        
        # Check if we already sent report today
        report_sent_file = f"report_sent_{tracker.bot_id}_{today_str}.txt"
        
        if not os.path.exists(report_sent_file):
            print(f"📧 Sending daily report for {tracker.bot_id} at {report_time}...")
            
            # Send report
            if email_reporter.generate_daily_report(min_holding_days=min_holding_days):
                # Mark as sent
                with open(report_sent_file, 'w') as f:
                    f.write(now.isoformat())
                print(f"✅ Daily report sent for {tracker.bot_id}")
            else:
                print(f"❌ Failed to send daily report for {tracker.bot_id}")
            return True
    
    return False

# ==================== MAIN TEST FUNCTION ====================
if __name__ == "__main__":
    print("🤖 Bot Tracker Module")
    print("This module provides shared email and performance tracking for trading bots.")
    print("\nUsage:")
    print("   from bot_tracker import PerformanceTracker, EmailReporter")
    print("   from bot_tracker import check_and_send_daily_report")
    print("\nExample:")
    print("   tracker = PerformanceTracker(allocated_capital=100000, bot_id='MyBot')")
    print("   email_reporter = EmailReporter(config)")
    print("   email_reporter.set_tracker(tracker)")
