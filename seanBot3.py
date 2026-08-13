import yfinance as yf
import pandas as pd
import numpy as np
from datetime import datetime, timedelta
import warnings
warnings.filterwarnings('ignore')
import requests
import json

class SeanStyleOptionsScanner:
    """
    Closer to Sean's (SRxTrades) actual trading style:
    1. Visual pattern recognition
    2. Options flow analysis
    3. Multi-timeframe confirmation
    4. IV rank for timing
    5. Risk-adjusted setups
    """
    
    def __init__(self):
        self.risk_on = True  # SPY above 200 MA
        self.vix_level = 0
        self.sector_rotation = {}
        
    def get_market_context(self):
        """Check overall market conditions like Sean does"""
        try:
            spy = yf.Ticker("SPY")
            spy_data = spy.history(period='3mo')
            spy_200ma = spy_data['Close'].rolling(200).mean().iloc[-1]
            spy_current = spy_data['Close'].iloc[-1]
            
            vix = yf.Ticker("^VIX")
            vix_data = vix.history(period='1mo')
            self.vix_level = vix_data['Close'].iloc[-1]
            
            # Market regime
            if spy_current > spy_200ma:
                self.risk_on = True
                market_regime = "BULLISH (SPY > 200MA)"
            else:
                self.risk_on = False
                market_regime = "CAUTIOUS (SPY < 200MA)"
            
            # VIX context
            if self.vix_level < 15:
                vix_context = "LOW VIX - Premium selling favored"
            elif self.vix_level > 25:
                vix_context = "HIGH VIX - Long options favored"
            else:
                vix_context = "NORMAL VIX - Neutral"
            
            return {
                'market_regime': market_regime,
                'spy_200ma_position': ((spy_current / spy_200ma) - 1) * 100,
                'vix_level': self.vix_level,
                'vix_context': vix_context,
                'risk_on': self.risk_on
            }
        except:
            return {'market_regime': 'UNKNOWN', 'risk_on': True}
    
    def scan_ticker_sean_style(self, ticker):
        """
        Sean's actual scanning process:
        1. Look for clear chart patterns
        2. Check volume confirmation
        3. Identify support/resistance levels
        4. Check options flow
        5. Evaluate IV rank
        6. Determine risk/reward
        """
        try:
            print(f"\n🔍 Scanning {ticker} (Sean's Method)...")
            
            # Get data for different timeframes
            daily = yf.Ticker(ticker).history(period='3mo', interval='1d')
            hourly = yf.Ticker(ticker).history(period='10d', interval='1h')
            
            if len(daily) < 20:
                return None
            
            current_price = daily['Close'].iloc[-1]
            
            # 1. IDENTIFY KEY LEVELS (Sean looks for these visually)
            key_levels = self._identify_key_levels(daily)
            
            # 2. CHECK FOR BREAKOUTS/BREAKDOWNS
            pattern_signals = self._find_chart_patterns(daily, hourly)
            
            # 3. VOLUME ANALYSIS (Sean emphasizes volume confirmation)
            volume_signals = self._analyze_volume(daily, hourly)
            
            # 4. MULTI-TIMEFRAME ALIGNMENT
            timeframe_alignment = self._check_timeframe_alignment(daily, hourly)
            
            # 5. GET OPTIONS DATA (IV rank, open interest)
            options_data = self._get_options_metrics(ticker, current_price)
            
            # 6. GENERATE SETUP (Like Sean's tweet setups)
            setup = self._generate_setup(
                ticker, current_price, key_levels, 
                pattern_signals, volume_signals, 
                timeframe_alignment, options_data
            )
            
            return {
                'ticker': ticker,
                'price': current_price,
                'key_levels': key_levels,
                'patterns': pattern_signals,
                'volume': volume_signals,
                'timeframes': timeframe_alignment,
                'options': options_data,
                'setup': setup
            }
            
        except Exception as e:
            print(f"Error scanning {ticker}: {str(e)}")
            return None
    
    def _identify_key_levels(self, df):
        """Identify support/resistance like Sean marks on charts"""
        # Recent highs/lows
        recent_high_20 = df['High'].iloc[-20:-1].max()
        recent_low_20 = df['Low'].iloc[-20:-1].min()
        
        # Swing highs/lows
        swing_highs = self._find_swing_highs(df, lookback=10)
        swing_lows = self._find_swing_lows(df, lookback=10)
        
        # Round numbers (psychological levels)
        current_price = df['Close'].iloc[-1]
        nearest_round_down = (current_price // 10) * 10
        nearest_round_up = ((current_price // 10) + 1) * 10
        
        return {
            'resistance': min(recent_high_20, nearest_round_up),
            'support': max(recent_low_20, nearest_round_down),
            'swing_highs': swing_highs[-3:] if len(swing_highs) > 0 else [],
            'swing_lows': swing_lows[-3:] if len(swing_lows) > 0 else [],
            'current_vs_resistance': ((current_price / recent_high_20) - 1) * 100,
            'current_vs_support': ((current_price / recent_low_20) - 1) * 100
        }
    
    def _find_swing_highs(self, df, lookback=5):
        """Find swing highs (higher highs)"""
        highs = []
        for i in range(lookback, len(df) - lookback):
            if df['High'].iloc[i] == df['High'].iloc[i-lookback:i+lookback+1].max():
                highs.append(df['High'].iloc[i])
        return highs
    
    def _find_swing_lows(self, df, lookback=5):
        """Find swing lows (lower lows)"""
        lows = []
        for i in range(lookback, len(df) - lookback):
            if df['Low'].iloc[i] == df['Low'].iloc[i-lookback:i+lookback+1].min():
                lows.append(df['Low'].iloc[i])
        return lows
    
    def _find_chart_patterns(self, daily_df, hourly_df):
        """Identify patterns Sean looks for"""
        patterns = []
        
        # Daily patterns
        daily_close = daily_df['Close']
        daily_high = daily_df['High']
        daily_low = daily_df['Low']
        
        # 1. Higher Highs / Lower Lows
        if len(daily_close) >= 5:
            if daily_close.iloc[-1] > daily_close.iloc[-5]:
                patterns.append("Higher Highs (Bullish)")
            elif daily_close.iloc[-1] < daily_close.iloc[-5]:
                patterns.append("Lower Lows (Bearish)")
        
        # 2. Inside/Outside bars
        prev_range = daily_high.iloc[-2] - daily_low.iloc[-2]
        current_range = daily_high.iloc[-1] - daily_low.iloc[-1]
        
        if current_range < 0.7 * prev_range:
            patterns.append("Inside Bar (Consolidation)")
        elif current_range > 1.3 * prev_range:
            patterns.append("Outside Bar (Expansion)")
        
        # 3. Trend determination
        sma_20 = daily_close.rolling(20).mean().iloc[-1]
        sma_50 = daily_close.rolling(50).mean().iloc[-1]
        
        if daily_close.iloc[-1] > sma_20 > sma_50:
            patterns.append("Uptrend (All timeframes)")
        elif daily_close.iloc[-1] < sma_20 < sma_50:
            patterns.append("Downtrend (All timeframes)")
        else:
            patterns.append("Mixed/Ranging")
        
        # 4. Hourly momentum
        hourly_close = hourly_df['Close']
        if len(hourly_close) >= 20:
            hourly_sma_20 = hourly_close.rolling(20).mean().iloc[-1]
            if hourly_close.iloc[-1] > hourly_sma_20:
                patterns.append("Hourly Bullish")
            else:
                patterns.append("Hourly Bearish")
        
        return patterns
    
    def _analyze_volume(self, daily_df, hourly_df):
        """Volume analysis like Sean emphasizes"""
        signals = []
        
        # Daily volume
        avg_daily_volume = daily_df['Volume'].iloc[-20:].mean()
        current_daily_volume = daily_df['Volume'].iloc[-1]
        volume_ratio_daily = current_daily_volume / avg_daily_volume
        
        if volume_ratio_daily > 1.5:
            signals.append(f"High Volume Day ({volume_ratio_daily:.1f}x avg)")
        
        # Volume trend
        volume_sma_5 = daily_df['Volume'].iloc[-5:].mean()
        volume_sma_20 = daily_df['Volume'].iloc[-20:].mean()
        
        if volume_sma_5 > volume_sma_20:
            signals.append("Volume Increasing")
        
        # Volume-price correlation
        price_change = ((daily_df['Close'].iloc[-1] / daily_df['Close'].iloc[-5]) - 1) * 100
        if price_change > 2 and volume_ratio_daily > 1.2:
            signals.append("Volume Confirmed Breakout")
        elif price_change < -2 and volume_ratio_daily > 1.2:
            signals.append("Volume Confirmed Breakdown")
        
        return signals
    
    def _check_timeframe_alignment(self, daily_df, hourly_df):
        """Check if multiple timeframes agree"""
        alignment = []
        
        # Daily trend
        daily_close = daily_df['Close']
        daily_sma_20 = daily_close.rolling(20).mean().iloc[-1]
        daily_sma_50 = daily_close.rolling(50).mean().iloc[-1]
        
        # Hourly trend
        hourly_close = hourly_df['Close']
        if len(hourly_close) >= 20:
            hourly_sma_20 = hourly_close.rolling(20).mean().iloc[-1]
            
            # Check alignment
            daily_bullish = daily_close.iloc[-1] > daily_sma_20
            hourly_bullish = hourly_close.iloc[-1] > hourly_sma_20
            
            if daily_bullish and hourly_bullish:
                alignment.append("ALIGNED BULLISH (D+H)")
            elif not daily_bullish and not hourly_bullish:
                alignment.append("ALIGNED BEARISH (D+H)")
            else:
                alignment.append("MISALIGNED (Caution)")
        
        # Weekly perspective (using daily data)
        weekly_change = ((daily_close.iloc[-1] / daily_close.iloc[-5]) - 1) * 100
        if weekly_change > 5:
            alignment.append("Strong Weekly Trend")
        
        return alignment
    
    def _get_options_metrics(self, ticker, current_price):
        """Get options-specific metrics Sean would check"""
        try:
            stock = yf.Ticker(ticker)
            
            # Get options chain for nearest expiration
            try:
                expirations = stock.options
                if expirations:
                    nearest_exp = expirations[0]
                    opt_chain = stock.option_chain(nearest_exp)
                    
                    # Find ATM options
                    calls = opt_chain.calls
                    puts = opt_chain.puts
                    
                    # Find strikes closest to current price
                    atm_call = calls.iloc[(calls['strike'] - current_price).abs().argsort()[0]]
                    atm_put = puts.iloc[(puts['strike'] - current_price).abs().argsort()[0]]
                    
                    # Implied Volatility
                    avg_iv = (atm_call['impliedVolatility'] + atm_put['impliedVolatility']) / 2
                    
                    # Open interest analysis
                    total_oi = calls['openInterest'].sum() + puts['openInterest'].sum()
                    call_put_ratio = calls['openInterest'].sum() / puts['openInterest'].sum() if puts['openInterest'].sum() > 0 else 1
                    
                    options_metrics = {
                        'nearest_expiry': nearest_exp,
                        'atm_call_iv': atm_call['impliedVolatility'],
                        'atm_put_iv': atm_put['impliedVolatility'],
                        'avg_iv': avg_iv,
                        'call_put_ratio': call_put_ratio,
                        'total_oi': total_oi,
                        'iv_rank': self._estimate_iv_rank(ticker, avg_iv)
                    }
                else:
                    options_metrics = {
                        'nearest_expiry': 'No options',
                        'avg_iv': 0.3,
                        'call_put_ratio': 1,
                        'iv_rank': 'UNKNOWN'
                    }
            except:
                options_metrics = {
                    'nearest_expiry': 'Error fetching',
                    'avg_iv': 0.3,
                    'call_put_ratio': 1,
                    'iv_rank': 'UNKNOWN'
                }
            
            return options_metrics
            
        except Exception as e:
            return {
                'nearest_expiry': 'Error',
                'avg_iv': 0.3,
                'call_put_ratio': 1,
                'iv_rank': 'UNKNOWN'
            }
    
    def _estimate_iv_rank(self, ticker, current_iv):
        """Estimate IV rank (0-100%)"""
        # Simplified estimation
        if current_iv < 0.2:
            return "LOW (<20%) - Consider buying options"
        elif current_iv < 0.4:
            return "MODERATE (20-40%) - Neutral"
        elif current_iv < 0.6:
            return "HIGH (40-60%) - Consider selling options"
        else:
            return "VERY HIGH (>60%) - Fade extremes"
    
    def _generate_setup(self, ticker, price, levels, patterns, volume, timeframes, options):
        """Generate a trading setup like Sean posts"""
        
        # Determine bias based on patterns
        bullish_patterns = ['Higher Highs (Bullish)', 'Uptrend (All timeframes)', 'Hourly Bullish']
        bearish_patterns = ['Lower Lows (Bearish)', 'Downtrend (All timeframes)', 'Hourly Bearish']
        
        bullish_count = sum(1 for p in patterns if p in bullish_patterns)
        bearish_count = sum(1 for p in patterns if p in bearish_patterns)
        
        # Volume confirmation
        volume_confirmed = any('Volume Confirmed' in v for v in volume)
        
        # Timeframe alignment
        timeframe_confirmed = any('ALIGNED' in t for t in timeframes)
        
        # Generate setup type
        if bullish_count > bearish_count and timeframe_confirmed:
            if volume_confirmed:
                setup_type = "BREAKOUT PLAY"
                direction = "LONG CALLS"
                reasoning = "Bullish alignment with volume confirmation"
            else:
                setup_type = "TREND FOLLOW"
                direction = "LONG CALLS"
                reasoning = "Bullish trend but needs volume"
        elif bearish_count > bullish_count and timeframe_confirmed:
            if volume_confirmed:
                setup_type = "BREAKDOWN PLAY"
                direction = "LONG PUTS"
                reasoning = "Bearish alignment with volume confirmation"
            else:
                setup_type = "TREND FOLLOW"
                direction = "LONG PUTS"
                reasoning = "Bearish trend but needs volume"
        else:
            setup_type = "RANGE PLAY"
            direction = "WAIT FOR BREAKOUT"
            reasoning = "Mixed signals - wait for confirmation"
        
        # Risk levels
        risk_to_reward = self._calculate_risk_reward(price, levels)
        
        # Options strategy based on IV
        iv_advice = self._get_iv_advice(options['iv_rank'])
        
        # Entry/Exit levels (like Sean draws)
        if 'Bullish' in direction:
            entry = price * 0.99  # Slight pullback
            stop_loss = levels['support'] * 0.98
            take_profit = levels['resistance'] * 1.02
        elif 'Bearish' in direction:
            entry = price * 1.01  # Slight bounce
            stop_loss = levels['resistance'] * 1.02
            take_profit = levels['support'] * 0.98
        else:
            entry = price
            stop_loss = None
            take_profit = None
        
        return {
            'setup_type': setup_type,
            'direction': direction,
            'reasoning': reasoning,
            'entry_suggestion': entry,
            'stop_loss': stop_loss,
            'take_profit': take_profit,
            'risk_reward': risk_to_reward,
            'iv_advice': iv_advice,
            'confidence': self._calculate_confidence(bullish_count, bearish_count, volume_confirmed, timeframe_confirmed)
        }
    
    def _calculate_risk_reward(self, price, levels):
        """Calculate risk/reward ratio"""
        risk = abs(price - levels['support'])
        reward = abs(levels['resistance'] - price)
        
        if risk > 0:
            rr_ratio = reward / risk
            if rr_ratio >= 2:
                return f"GOOD ({rr_ratio:.1f}:1)"
            elif rr_ratio >= 1.5:
                return f"OK ({rr_ratio:.1f}:1)"
            else:
                return f"POOR ({rr_ratio:.1f}:1)"
        return "N/A"
    
    def _get_iv_advice(self, iv_rank):
        """Get options strategy based on IV"""
        if 'LOW' in iv_rank:
            return "Low IV - Consider buying options (cheap premium)"
        elif 'HIGH' in iv_rank or 'VERY HIGH' in iv_rank:
            return "High IV - Consider selling options or spreads"
        else:
            return "Moderate IV - Neutral options strategies"
    
    def _calculate_confidence(self, bull_count, bear_count, volume_confirmed, timeframe_confirmed):
        """Calculate confidence score 1-10"""
        score = 0
        
        if bull_count > bear_count or bear_count > bull_count:
            score += 3  # Clear bias
        
        if volume_confirmed:
            score += 3  # Volume confirmation
        
        if timeframe_confirmed:
            score += 2  # Multi-timeframe alignment
        
        if score >= 6:
            return "HIGH"
        elif score >= 4:
            return "MEDIUM"
        else:
            return "LOW"
    
    def print_sean_style_report(self, scan_results, market_context):
        """Print results in Sean's style"""
        print("\n" + "=" * 100)
        print("SEAN'S STYLE OPTIONS SCANNER")
        print("=" * 100)
        print(f"Scan Time: {datetime.now().strftime('%Y-%m-%d %H:%M')}")
        print(f"Market Regime: {market_context['market_regime']}")
        print(f"VIX: {market_context['vix_level']:.1f} - {market_context['vix_context']}")
        print("=" * 100)
        
        for result in scan_results:
            if not result:
                continue
                
            print(f"\n{'#' * 80}")
            print(f"📈 {result['ticker']} @ ${result['price']:.2f}")
            print(f"{'#' * 80}")
            
            # Setup
            setup = result['setup']
            print(f"\n🎯 SETUP: {setup['setup_type']}")
            print(f"📊 DIRECTION: {setup['direction']}")
            print(f"💭 REASONING: {setup['reasoning']}")
            print(f"🎚️  CONFIDENCE: {setup['confidence']}")
            
            # Key Levels
            levels = result['key_levels']
            print(f"\n📍 KEY LEVELS:")
            print(f"   Resistance: ${levels['resistance']:.2f} ({levels['current_vs_resistance']:+.1f}%)")
            print(f"   Support: ${levels['support']:.2f} ({levels['current_vs_support']:+.1f}%)")
            
            # Patterns
            if result['patterns']:
                print(f"\n📊 PATTERNS:")
                for pattern in result['patterns'][:3]:  # Show top 3
                    print(f"   • {pattern}")
            
            # Volume
            if result['volume']:
                print(f"\n📈 VOLUME:")
                for vol_signal in result['volume']:
                    print(f"   • {vol_signal}")
            
            # Options Data
            options = result['options']
            print(f"\n📊 OPTIONS DATA:")
            print(f"   IV Rank: {options['iv_rank']}")
            print(f"   Avg IV: {options['avg_iv']:.1%}")
            print(f"   Call/Put Ratio: {options['call_put_ratio']:.2f}")
            
            # Trading Plan
            if setup['entry_suggestion']:
                print(f"\n🎯 TRADING PLAN:")
                print(f"   Entry: ${setup['entry_suggestion']:.2f}")
                if setup['stop_loss']:
                    print(f"   Stop: ${setup['stop_loss']:.2f}")
                if setup['take_profit']:
                    print(f"   Target: ${setup['take_profit']:.2f}")
                print(f"   R/R: {setup['risk_reward']}")
                print(f"   IV Advice: {setup['iv_advice']}")
            
            print(f"\n{'-' * 80}")

# Main interactive scanner
def main():
    """Interactive scanner with Sean's methodology"""
    scanner = SeanStyleOptionsScanner()
    
    print("\n" + "=" * 100)
    print("SEAN'S STYLE OPTIONS SCANNER (SRxTrades Methodology)")
    print("=" * 100)
    print("\nThis scanner emulates Sean's manual chart analysis process:")
    print("1. Visual pattern recognition")
    print("2. Multi-timeframe confirmation")
    print("3. Volume analysis")
    print("4. Options metrics (IV, OI)")
    print("5. Risk-adjusted setups")
    print("=" * 100)
    
    # Get market context first
    print("\n📊 Checking market context...")
    market_context = scanner.get_market_context()
    
    while True:
        print("\n" + "=" * 100)
        print("\nEnter stock tickers (comma separated):")
        print("Examples: AAPL,TSLA,NVDA or SPY,QQQ,IWM")
        print("Type 'quit' to exit")
        
        user_input = input("\nTickers: ").strip().upper()
        
        if user_input.lower() == 'quit':
            print("\nGood luck trading! 🎯")
            break
        
        if not user_input:
            continue
        
        # Parse tickers
        tickers = [t.strip() for t in user_input.split(',') if t.strip()]
        
        print(f"\n🔍 Scanning {len(tickers)} tickers...")
        
        # Scan each ticker
        results = []
        for ticker in tickers:
            result = scanner.scan_ticker_sean_style(ticker)
            if result:
                results.append(result)
        
        # Print results
        if results:
            scanner.print_sean_style_report(results, market_context)
            
            # Summary
            print("\n" + "=" * 100)
            print("📈 SCAN SUMMARY")
            print("=" * 100)
            
            calls = [r for r in results if 'CALLS' in r['setup']['direction']]
            puts = [r for r in results if 'PUTS' in r['setup']['direction']]
            waits = [r for r in results if 'WAIT' in r['setup']['direction']]
            
            print(f"Total Scanned: {len(results)}")
            print(f"Long Calls Setup: {len(calls)}")
            print(f"Long Puts Setup: {len(puts)}")
            print(f"Wait/Neutral: {len(waits)}")
            
            # Top setups
            if calls or puts:
                print(f"\n🎯 TOP SETUPS:")
                for result in results[:3]:  # Show top 3
                    if 'WAIT' not in result['setup']['direction']:
                        print(f"  • {result['ticker']}: {result['setup']['direction']} "
                              f"({result['setup']['confidence']} confidence)")
        else:
            print("\n❌ No valid setups found. Try different tickers.")

if __name__ == "__main__":
    main()
