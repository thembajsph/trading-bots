# trade_monitor.py
#!/usr/bin/env python3
"""
Monitor IBKR for trades and auto-track them
"""
from ib_insync import IB, Trade
import time
from bot_tracker import PerformanceTracker, EmailReporter

class TradeMonitor:
    def __init__(self):
        self.ib = IB()
        self.trackers = {}  # bot_id -> tracker
        
    def connect(self):
        self.ib.connect('127.0.0.1', 4002, clientId=999)
        
    def setup_trackers(self):
        """Setup trackers for all bots"""
        bots = ["AlphaBot_01", "PatternBot_02", "KotegawaBot_03", 
                "OptionsBot_04", "EnhancedOptionsBot_05"]
        
        for bot_id in bots:
            self.trackers[bot_id] = PerformanceTracker(
                allocated_capital=100000,
                bot_id=bot_id
            )
    
    def monitor_trades(self):
        """Monitor for new trades"""
        print("👀 Monitoring IBKR for trades...")
        
        while True:
            try:
                # Get all trades from IBKR
                trades = self.ib.trades()
                
                for trade in trades:
                    if trade.orderStatus.status == 'Filled':
                        self.process_trade(trade)
                
                time.sleep(5)
                
            except Exception as e:
                print(f"⚠️ Monitor error: {e}")
                time.sleep(30)
    
    def process_trade(self, trade: Trade):
        """Process a filled trade"""
        print(f"📈 Trade filled: {trade.contract.symbol} {trade.order.action} {trade.orderStatus.filled}")
        # You'd need to map trades to bots here...
        
# This is more complex but would auto-track without bot modifications
