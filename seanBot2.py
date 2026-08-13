import yfinance as yf
import pandas as pd
from datetime import datetime

class SimpleChopApp:
    """Simple Chop Prevention App using SPY/QQQ EMA sentiment only"""
    
    def __init__(self):
        self.etfs = ['SPY', 'QQQ']
        self.ema_periods = [8, 21, 50]
        
    def get_etf_data(self, etf):
        """Get ETF data and calculate EMAs"""
        try:
            stock = yf.Ticker(etf)
            data = stock.history(period='3mo')
            
            # Calculate EMAs
            for period in self.ema_periods:
                data[f'EMA_{period}'] = data['Close'].ewm(span=period, adjust=False).mean()
            
            return data
        except:
            return None
    
    def check_ema_position(self, data):
        """Check if price is above/below EMAs"""
        if data is None or len(data) < 50:
            return None
        
        current_price = data['Close'].iloc[-1]
        ema_status = {}
        
        for period in self.ema_periods:
            ema_value = data[f'EMA_{period}'].iloc[-1]
            ema_status[period] = {
                'value': ema_value,
                'price_above': current_price > ema_value,
                'distance_pct': ((current_price - ema_value) / ema_value) * 100
            }
        
        # Count how many EMAs price is above
        above_count = sum([1 for period in self.ema_periods if ema_status[period]['price_above']])
        
        # Determine sentiment
        if above_count == 3:
            sentiment = 'STRONG BULL'
            action = 'LONG with FULL SIZE'
        elif above_count == 2:
            sentiment = 'MILD BULL'
            action = 'LONG with REDUCED SIZE'
        elif above_count == 1:
            sentiment = 'NEUTRAL'
            action = 'TRADE SELECTIVELY'
        else:  # above_count == 0
            sentiment = 'BEARISH'
            action = 'AVOID or SHORT BIAS'
        
        return {
            'price': current_price,
            'sentiment': sentiment,
            'action': action,
            'above_count': above_count,
            'ema_status': ema_status
        }
    
    def get_market_sentiment(self):
        """Get overall market sentiment from SPY/QQQ"""
        print("\n" + "="*60)
        print("💰 SIMPLE CHOP PREVENTION APP")
        print("="*60)
        print("Rules:")
        print("1. SPY/QQQ above ALL 3 EMAs → LONG with FULL SIZE")
        print("2. SPY/QQQ below ALL 3 EMAs → AVOID or SHORT BIAS")
        print("="*60)
        
        results = {}
        
        for etf in self.etfs:
            print(f"\n📊 Analyzing {etf}...")
            data = self.get_etf_data(etf)
            
            if data is None:
                print(f"❌ Could not fetch data for {etf}")
                continue
            
            analysis = self.check_ema_position(data)
            
            if analysis:
                results[etf] = analysis
                
                # Display results
                print(f"   Price: ${analysis['price']:.2f}")
                print(f"   Sentiment: {analysis['sentiment']}")
                print(f"   Action: {analysis['action']}")
                
                # Show EMA status
                print("   EMA Status:")
                for period in self.ema_periods:
                    status = analysis['ema_status'][period]
                    symbol = "✅" if status['price_above'] else "❌"
                    distance = f"+{status['distance_pct']:.1f}%" if status['distance_pct'] > 0 else f"{status['distance_pct']:.1f}%"
                    print(f"     EMA {period}: ${status['value']:.2f} {symbol} ({distance})")
        
        # Determine overall market sentiment
        if results:
            self.display_overall_sentiment(results)
        
        return results
    
    def display_overall_sentiment(self, results):
        """Display overall market sentiment"""
        print("\n" + "="*60)
        print("🎯 OVERALL MARKET SENTIMENT")
        print("="*60)
        
        # Calculate average above count
        total_above = sum([results[etf]['above_count'] for etf in results])
        avg_above = total_above / len(results)
        
        # Determine overall sentiment
        if avg_above >= 2.5:
            overall_sentiment = "STRONG BULLISH"
            overall_action = "LONG with FULL CONVICTION"
            color = "🟢"
        elif avg_above >= 1.5:
            overall_sentiment = "MILD BULLISH"
            overall_action = "LONG with CAUTION"
            color = "🟡"
        elif avg_above >= 0.5:
            overall_sentiment = "NEUTRAL"
            overall_action = "TRADE SELECTIVELY"
            color = "⚪"
        else:
            overall_sentiment = "BEARISH"
            overall_action = "AVOID TRADING or SHORT BIAS"
            color = "🔴"
        
        print(f"\n{color} {overall_sentiment}")
        print(f"   Action: {overall_action}")
        print(f"   Average EMAs above: {avg_above:.1f}/3")
        
        # Display ETF-specific recommendations
        print("\n📋 ETF-SPECIFIC RECOMMENDATIONS:")
        for etf in self.etfs:
            if etf in results:
                sentiment = results[etf]['sentiment']
                action = results[etf]['action']
                
                if 'STRONG BULL' in sentiment:
                    symbol = "🚀"
                elif 'MILD BULL' in sentiment:
                    symbol = "✅"
                elif 'NEUTRAL' in sentiment:
                    symbol = "👀"
                else:
                    symbol = "⛔"
                
                print(f"   {symbol} {etf}: {action}")
        
        print("\n" + "="*60)
        print("💡 Quick Decision Guide:")
        print("-"*60)
        print("🟢 STRONG BULL: Trade long with full size")
        print("🟡 MILD BULL: Trade long with reduced size")
        print("⚪ NEUTRAL: Be very selective, small size only")
        print("🔴 BEARISH: Avoid trading or look for short setups")
        print("="*60)
    
    def monitor_market(self, interval_minutes=5):
        """Monitor market sentiment continuously"""
        print("\n🔔 Starting market monitor...")
        print("Press Ctrl+C to stop\n")
        
        try:
            import time
            while True:
                print(f"\n[{datetime.now().strftime('%H:%M:%S')}] Checking market...")
                self.get_market_sentiment()
                print(f"\n⏰ Next update in {interval_minutes} minutes...")
                time.sleep(interval_minutes * 60)
                
        except KeyboardInterrupt:
            print("\n\n👋 Monitoring stopped")

# Simple CLI Interface
def main():
    app = SimpleChopApp()
    
    while True:
        print("\n" + "="*60)
        print("SIMPLE CHOP PREVENTION MENU")
        print("="*60)
        print("1. Check current market sentiment")
        print("2. Monitor market (auto-refresh)")
        print("3. Check specific ETF")
        print("4. Quick sentiment check")
        print("5. Exit")
        print("="*60)
        
        choice = input("\nSelect option (1-5): ").strip()
        
        if choice == '1':
            app.get_market_sentiment()
            
        elif choice == '2':
            try:
                minutes = int(input("Refresh interval (minutes): ") or 5)
                app.monitor_market(minutes)
            except ValueError:
                print("❌ Invalid input. Using 5 minutes.")
                app.monitor_market(5)
                
        elif choice == '3':
            etf = input("Enter ETF (SPY/QQQ/IWM/DIA): ").strip().upper()
            if etf:
                data = app.get_etf_data(etf)
                if data:
                    analysis = app.check_ema_position(data)
                    if analysis:
                        print(f"\n📊 {etf} Analysis:")
                        print(f"   Price: ${analysis['price']:.2f}")
                        print(f"   Sentiment: {analysis['sentiment']}")
                        print(f"   Action: {analysis['action']}")
                        print(f"   EMAs above: {analysis['above_count']}/3")
                else:
                    print(f"❌ Could not fetch data for {etf}")
                    
        elif choice == '4':
            # Ultra quick check
            print("\n⚡ Quick Sentiment Check:")
            
            for etf in ['SPY', 'QQQ']:
                data = app.get_etf_data(etf)
                if data:
                    analysis = app.check_ema_position(data)
                    if analysis:
                        symbol = "✅" if analysis['above_count'] >= 2 else "❌"
                        print(f"   {symbol} {etf}: {analysis['sentiment']} ({analysis['above_count']}/3 EMAs)")
            
            print("\n🎯 Quick Action:")
            spy_data = app.get_etf_data('SPY')
            qqq_data = app.get_etf_data('QQQ')
            
            if spy_data and qqq_data:
                spy_analysis = app.check_ema_position(spy_data)
                qqq_analysis = app.check_ema_position(qqq_data)
                
                if spy_analysis and qqq_analysis:
                    if spy_analysis['above_count'] == 3 and qqq_analysis['above_count'] == 3:
                        print("   🚀 GO LONG - Full size (Both above all EMAs)")
                    elif spy_analysis['above_count'] == 0 and qqq_analysis['above_count'] == 0:
                        print("   ⛔ AVOID - Both below all EMAs")
                    else:
                        print("   ⚡ CAUTION - Mixed signals, trade selectively")
                        
        elif choice == '5':
            print("\n👋 Goodbye!")
            break
            
        else:
            print("❌ Invalid choice. Please select 1-5.")
        
        input("\nPress Enter to continue...")

# One-liner function for quick sentiment
def market_sentiment():
    """One-line function to get market sentiment"""
    app = SimpleChopApp()
    results = app.get_market_sentiment()
    
    if results:
        spy_count = results.get('SPY', {}).get('above_count', 0)
        qqq_count = results.get('QQQ', {}).get('above_count', 0)
        
        if spy_count == 3 and qqq_count == 3:
            return "🟢 BULLISH - Trade long"
        elif spy_count >= 2 or qqq_count >= 2:
            return "🟡 CAUTIOUS - Trade selectively"
        else:
            return "🔴 BEARISH - Avoid trading"

# Minimal version - just the core logic
def ultra_simple_sentiment():
    """Ultra minimal version - returns just the sentiment"""
    try:
        # Get SPY data
        spy = yf.Ticker('SPY')
        spy_data = spy.history(period='1mo')
        
        # Calculate EMAs
        for period in [8, 21, 50]:
            spy_data[f'EMA_{period}'] = spy_data['Close'].ewm(span=period, adjust=False).mean()
        
        # Check position
        current_price = spy_data['Close'].iloc[-1]
        above_count = 0
        
        for period in [8, 21, 50]:
            if current_price > spy_data[f'EMA_{period}'].iloc[-1]:
                above_count += 1
        
        # Return sentiment
        if above_count == 3:
            return "🚀 BULLISH: Trade LONG (SPY above all EMAs)"
        elif above_count == 0:
            return "⛔ BEARISH: AVOID trading (SPY below all EMAs)"
        elif above_count >= 2:
            return "✅ CAUTIOUS: Trade selectively"
        else:
            return "⚠️ NEUTRAL: Be very careful"
            
    except:
        return "❌ Error fetching data"

# Run the app
if __name__ == "__main__":
    # For super simple usage:
    # print(market_sentiment())
    
    # Or run the full interactive app:
    main()
