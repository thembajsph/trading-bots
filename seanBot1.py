import pandas as pd
import numpy as np
import yfinance as yf
from datetime import datetime, timedelta
import warnings
import concurrent.futures
from typing import List, Dict, Optional
warnings.filterwarnings('ignore')

class MultiTickerAnalyzer:
    def __init__(self, period='6mo', max_workers=5):
        """
        Initialize multi-ticker analyzer
        
        Args:
            period (str): Time period for analysis
            max_workers (int): Maximum parallel threads for fetching data
        """
        self.period = period
        self.max_workers = max_workers
        self.results = []
        self.top_picks = []
        
    def analyze_ticker(self, ticker: str) -> Optional[Dict]:
        """
        Analyze a single ticker using Sean's strategy
        
        Returns:
            Dict with analysis results or None if fails
        """
        try:
            analyzer = TradingStrategyAnalyzer(ticker, self.period)
            
            if not analyzer.fetch_data():
                return None
                
            analyzer.calculate_indicators()
            
            # Get current values
            current_price = analyzer.data['Close'].iloc[-1]
            ma_20 = analyzer.data['MA_20'].iloc[-1]
            ma_50 = analyzer.data['MA_50'].iloc[-1]
            ma_200 = analyzer.data['MA_200'].iloc[-1]
            volume_ratio = analyzer.data['Volume_Ratio'].iloc[-1]
            rsi = analyzer.data['RSI_14'].iloc[-1]
            
            # Calculate distances
            price_vs_ma20 = ((current_price - ma_20) / ma_20 * 100) if ma_20 > 0 else 0
            price_vs_ma50 = ((current_price - ma_50) / ma_50 * 100) if ma_50 > 0 else 0
            price_vs_ma200 = ((current_price - ma_200) / ma_200 * 100) if ma_200 > 0 else 0
            
            # Check alignment
            ma_aligned = ma_20 > ma_50 > ma_200
            ma20_above_50 = ma_20 > ma_50
            
            # Volume confirmation
            if volume_ratio > 1.5:
                volume_confirmation = "Strong"
                volume_score = 3
            elif volume_ratio > 1.2:
                volume_confirmation = "Moderate"
                volume_score = 2
            else:
                volume_confirmation = "Weak"
                volume_score = 1
            
            # Calculate composite score (0-100)
            score = self.calculate_score(
                price_vs_ma20=price_vs_ma20,
                price_vs_ma50=price_vs_ma50,
                ma_aligned=ma_aligned,
                ma20_above_50=ma20_above_50,
                volume_score=volume_score,
                rsi=rsi,
                price_vs_ma200=price_vs_ma200
            )
            
            # Get support/resistance
            sr = analyzer.identify_support_resistance()
            
            # Check for signals
            golden_cross, death_cross, _ = analyzer.analyze_ma_crossovers()
            has_golden_cross = golden_cross.iloc[-1] if len(golden_cross) > 0 else False
            has_death_cross = death_cross.iloc[-1] if len(death_cross) > 0 else False
            
            # Determine signal
            if has_golden_cross and volume_confirmation in ["Strong", "Moderate"] and ma_aligned:
                signal = "STRONG BUY"
                signal_score = 3
            elif ma_aligned and price_vs_ma20 > 0 and volume_confirmation != "Weak":
                signal = "BUY"
                signal_score = 2
            elif has_death_cross:
                signal = "SELL"
                signal_score = 0
            else:
                signal = "NEUTRAL"
                signal_score = 1
            
            # Get company info
            stock_info = yf.Ticker(ticker).info
            company_name = stock_info.get('longName', ticker)
            sector = stock_info.get('sector', 'N/A')
            market_cap = stock_info.get('marketCap', 0)
            
            return {
                'ticker': ticker,
                'company': company_name,
                'sector': sector,
                'price': current_price,
                'change_pct': ((current_price - analyzer.data['Close'].iloc[-2]) / analyzer.data['Close'].iloc[-2] * 100) if len(analyzer.data) > 1 else 0,
                'ma_20': ma_20,
                'ma_50': ma_50,
                'ma_200': ma_200,
                'price_vs_ma20_pct': price_vs_ma20,
                'price_vs_ma50_pct': price_vs_ma50,
                'price_vs_ma200_pct': price_vs_ma200,
                'ma_aligned': ma_aligned,
                'ma20_above_50': ma20_above_50,
                'volume_ratio': volume_ratio,
                'volume_confirmation': volume_confirmation,
                'rsi': rsi,
                'support': sr['support'],
                'resistance': sr['resistance'],
                'support_distance_pct': sr['support_distance_pct'],
                'resistance_distance_pct': sr['resistance_distance_pct'],
                'score': score,
                'signal': signal,
                'signal_score': signal_score,
                'has_golden_cross': has_golden_cross,
                'has_death_cross': has_death_cross,
                'market_cap': market_cap,
                'analysis_date': datetime.now()
            }
            
        except Exception as e:
            print(f"Error analyzing {ticker}: {str(e)[:100]}")
            return None
    
    def calculate_score(self, **kwargs) -> float:
        """
        Calculate composite score (0-100) based on Sean's strategy
        
        Scoring weights:
        - Price position vs MAs: 30 points
        - MA alignment: 25 points
        - Volume confirmation: 20 points
        - RSI momentum: 15 points
        - Support/resistance: 10 points
        """
        score = 0
        
        # Price vs MA20 (0-15 points)
        price_vs_ma20 = kwargs.get('price_vs_ma20', 0)
        if price_vs_ma20 > 5:
            score += 15
        elif price_vs_ma20 > 2:
            score += 12
        elif price_vs_ma20 > 0:
            score += 8
        elif price_vs_ma20 > -2:
            score += 4
        
        # Price vs MA50 (0-10 points)
        price_vs_ma50 = kwargs.get('price_vs_ma50', 0)
        if price_vs_ma50 > 5:
            score += 10
        elif price_vs_ma50 > 2:
            score += 8
        elif price_vs_ma50 > 0:
            score += 6
        elif price_vs_ma50 > -2:
            score += 3
        
        # Price vs MA200 (0-5 points)
        price_vs_ma200 = kwargs.get('price_vs_ma200', 0)
        if price_vs_ma200 > 0:
            score += 5
        
        # MA alignment (0-25 points)
        if kwargs.get('ma_aligned', False):
            score += 25
        elif kwargs.get('ma20_above_50', False):
            score += 15
        else:
            score += 5
        
        # Volume confirmation (0-20 points)
        volume_score = kwargs.get('volume_score', 1)
        if volume_score == 3:  # Strong
            score += 20
        elif volume_score == 2:  # Moderate
            score += 15
        else:  # Weak
            score += 5
        
        # RSI momentum (0-15 points)
        rsi = kwargs.get('rsi', 50)
        if 30 <= rsi <= 50:  # Bullish momentum
            score += 15
        elif 50 < rsi <= 70:  # Neutral
            score += 10
        elif rsi < 30:  # Oversold
            score += 12
        else:  # Overbought
            score += 5
        
        # Support/resistance bonus (0-10 points)
        if kwargs.get('support_distance_pct', 100) > 5:  # Good distance from support
            score += 5
        if kwargs.get('resistance_distance_pct', 0) > 5:  # Room to resistance
            score += 5
        
        return min(score, 100)
    
    def analyze_tickers(self, tickers: List[str]) -> pd.DataFrame:
        """
        Analyze multiple tickers in parallel
        
        Args:
            tickers: List of ticker symbols
            
        Returns:
            DataFrame with analysis results
        """
        print(f"\n🔍 Analyzing {len(tickers)} tickers...")
        print("=" * 80)
        
        self.results = []
        
        # Use ThreadPoolExecutor for parallel processing
        with concurrent.futures.ThreadPoolExecutor(max_workers=self.max_workers) as executor:
            # Submit all tickers for analysis
            future_to_ticker = {
                executor.submit(self.analyze_ticker, ticker): ticker 
                for ticker in tickers
            }
            
            # Process completed analyses
            completed = 0
            for future in concurrent.futures.as_completed(future_to_ticker):
                ticker = future_to_ticker[future]
                try:
                    result = future.result(timeout=30)
                    if result:
                        self.results.append(result)
                        score = result['score']
                        signal = result['signal']
                        print(f"✓ {ticker}: Score={score:.1f}, Signal={signal}")
                    else:
                        print(f"✗ {ticker}: Analysis failed")
                except Exception as e:
                    print(f"✗ {ticker}: Error - {str(e)[:50]}")
                
                completed += 1
                if completed % 10 == 0:
                    print(f"   Progress: {completed}/{len(tickers)}")
        
        # Convert to DataFrame
        if self.results:
            df = pd.DataFrame(self.results)
            
            # Sort by score and signal
            df['signal_priority'] = df['signal'].map({
                'STRONG BUY': 3,
                'BUY': 2,
                'NEUTRAL': 1,
                'SELL': 0
            })
            
            df = df.sort_values(['signal_priority', 'score'], ascending=[False, False])
            df = df.drop('signal_priority', axis=1)
            
            # Store top picks
            self.top_picks = df[df['signal'].isin(['STRONG BUY', 'BUY'])].head(10).to_dict('records')
            
            return df
        else:
            print("❌ No valid results obtained")
            return pd.DataFrame()
    
    def get_top_picks(self, min_score: float = 70, max_results: int = 10) -> pd.DataFrame:
        """
        Get top picks based on score and signal
        
        Args:
            min_score: Minimum score threshold
            max_results: Maximum number of results
            
        Returns:
            DataFrame with top picks
        """
        if not self.results:
            return pd.DataFrame()
        
        df = pd.DataFrame(self.results)
        
        # Filter and sort
        filtered = df[
            (df['score'] >= min_score) & 
            (df['signal'].isin(['STRONG BUY', 'BUY']))
        ].copy()
        
        filtered = filtered.sort_values(['signal', 'score'], ascending=[False, False])
        
        return filtered.head(max_results)
    
    def display_summary(self):
        """Display summary of analysis"""
        if not self.results:
            print("No results to display")
            return
        
        df = pd.DataFrame(self.results)
        
        print(f"\n{'='*80}")
        print("ANALYSIS SUMMARY")
        print("=" * 80)
        print(f"Total tickers analyzed: {len(self.results)}")
        print(f"Analysis period: {self.period}")
        print(f"Analysis date: {datetime.now().strftime('%Y-%m-%d %H:%M')}")
        print()
        
        # Signal distribution
        signal_counts = df['signal'].value_counts()
        print("📊 SIGNAL DISTRIBUTION:")
        for signal, count in signal_counts.items():
            pct = (count / len(df)) * 100
            print(f"   {signal}: {count} ({pct:.1f}%)")
        
        print()
        
        # Score statistics
        print("📈 SCORE STATISTICS:")
        print(f"   Average score: {df['score'].mean():.1f}")
        print(f"   Median score: {df['score'].median():.1f}")
        print(f"   Highest score: {df['score'].max():.1f}")
        print(f"   Lowest score: {df['score'].min():.1f}")
        
        print()
        
        # Sector distribution of top picks
        top_picks = self.get_top_picks(min_score=70, max_results=20)
        if not top_picks.empty:
            print("🏆 TOP PICKS BY SECTOR:")
            sector_counts = top_picks['sector'].value_counts().head(5)
            for sector, count in sector_counts.items():
                print(f"   {sector}: {count} stocks")
        
        print("=" * 80)
    
    def display_top_picks(self, n: int = 10):
        """Display top n picks in a formatted table"""
        top_picks = self.get_top_picks(min_score=60, max_results=n)
        
        if top_picks.empty:
            print("No qualifying picks found")
            return
        
        print(f"\n{'='*100}")
        print(f"TOP {len(top_picks)} PICKS")
        print("=" * 100)
        
        # Create formatted table
        display_df = top_picks[[
            'ticker', 'company', 'sector', 'price', 'change_pct',
            'score', 'signal', 'volume_confirmation', 'ma_aligned'
        ]].copy()
        
        # Format columns
        display_df.columns = ['Ticker', 'Company', 'Sector', 'Price', 'Chg%', 
                            'Score', 'Signal', 'Volume', 'MA Align']
        
        display_df['Price'] = display_df['Price'].apply(lambda x: f"${x:.2f}")
        display_df['Chg%'] = display_df['Chg%'].apply(lambda x: f"{x:+.1f}%")
        display_df['Score'] = display_df['Score'].apply(lambda x: f"{x:.1f}")
        
        # Add color coding
        def color_signal(val):
            if 'STRONG BUY' in val:
                return '🟢'
            elif 'BUY' in val:
                return '🟡'
            elif 'SELL' in val:
                return '🔴'
            else:
                return '⚪'
        
        display_df['Signal'] = display_df['Signal'].apply(color_signal) + ' ' + display_df['Signal']
        
        pd.set_option('display.max_columns', None)
        pd.set_option('display.width', None)
        pd.set_option('display.max_colwidth', 30)
        
        print(display_df.to_string(index=False))
        print("=" * 100)
    
    def export_results(self, filename: str = None):
        """Export results to CSV file"""
        if not self.results:
            print("No results to export")
            return
        
        if filename is None:
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            filename = f"trading_analysis_{timestamp}.csv"
        
        df = pd.DataFrame(self.results)
        df.to_csv(filename, index=False)
        print(f"✅ Results exported to: {filename}")
        
        # Export top picks separately
        top_picks = self.get_top_picks(min_score=70, max_results=20)
        if not top_picks.empty:
            top_filename = f"top_picks_{timestamp}.csv"
            top_picks.to_csv(top_filename, index=False)
            print(f"✅ Top picks exported to: {top_filename}")

# Keep your original TradingStrategyAnalyzer class here (same as provided)
class TradingStrategyAnalyzer:
    def __init__(self, ticker, period='6mo'):
        """
        Initialize the trading strategy analyzer
        
        Args:
            ticker (str): Stock ticker symbol
            period (str): Time period for analysis (e.g., '6mo', '1y')
        """
        self.ticker = ticker.upper()
        self.period = period
        self.data = None
        self.signals = []
        self.recommendations = []
        
    def fetch_data(self):
        """Fetch historical stock data"""
        try:
            stock = yf.Ticker(self.ticker)
            self.data = stock.history(period=self.period)
            if len(self.data) == 0:
                raise ValueError(f"No data found for {self.ticker}")
            return True
        except Exception as e:
            print(f"Error fetching data: {e}")
            return False
    
    def calculate_indicators(self):
        """Calculate all technical indicators"""
        # Moving Averages
        self.data['MA_20'] = self.data['Close'].rolling(window=20).mean()
        self.data['MA_50'] = self.data['Close'].rolling(window=50).mean()
        self.data['MA_200'] = self.data['Close'].rolling(window=200).mean()
        
        # Volume indicators
        self.data['Volume_MA_20'] = self.data['Volume'].rolling(window=20).mean()
        self.data['Volume_Ratio'] = self.data['Volume'] / self.data['Volume_MA_20']
        
        # Support and Resistance
        self.data['Support'] = self.data['Low'].rolling(window=20).min()
        self.data['Resistance'] = self.data['High'].rolling(window=20).max()
        
        # ATR for volatility
        high_low = self.data['High'] - self.data['Low']
        high_close = np.abs(self.data['High'] - self.data['Close'].shift())
        low_close = np.abs(self.data['Low'] - self.data['Close'].shift())
        ranges = pd.concat([high_low, high_close, low_close], axis=1)
        true_range = np.max(ranges, axis=1)
        self.data['ATR_14'] = true_range.rolling(window=14).mean()
        
        # RSI
        delta = self.data['Close'].diff()
        gain = (delta.where(delta > 0, 0)).rolling(window=14).mean()
        loss = (-delta.where(delta < 0, 0)).rolling(window=14).mean()
        rs = gain / loss
        self.data['RSI_14'] = 100 - (100 / (1 + rs))
        
    def analyze_ma_crossovers(self):
        """Analyze moving average crossovers"""
        # Check for Golden Cross (20-day MA crosses above 50-day MA)
        self.data['MA_20_above_50'] = self.data['MA_20'] > self.data['MA_50']
        golden_cross = (self.data['MA_20_above_50'] == True) & (self.data['MA_20_above_50'].shift(1) == False)
        
        # Check for Death Cross (20-day MA crosses below 50-day MA)
        death_cross = (self.data['MA_20_above_50'] == False) & (self.data['MA_20_above_50'].shift(1) == True)
        
        # Check MA alignment
        ma_aligned = (self.data['MA_20'] > self.data['MA_50']) & (self.data['MA_50'] > self.data['MA_200'])
        
        return golden_cross, death_cross, ma_aligned
    
    def check_volume_confirmation(self, index):
        """Check if volume confirms the price move"""
        recent_volume = self.data.loc[index, 'Volume_Ratio']
        
        if recent_volume > 1.5:
            return "Strong"  # Above average volume
        elif recent_volume > 1.2:
            return "Moderate"
        else:
            return "Weak"
    
    def identify_support_resistance(self):
        """Identify key support and resistance levels"""
        current_price = self.data['Close'].iloc[-1]
        current_support = self.data['Support'].iloc[-1]
        current_resistance = self.data['Resistance'].iloc[-1]
        
        support_distance = ((current_price - current_support) / current_price) * 100
        resistance_distance = ((current_resistance - current_price) / current_price) * 100
        
        return {
            'current_price': current_price,
            'support': current_support,
            'resistance': current_resistance,
            'support_distance_pct': support_distance,
            'resistance_distance_pct': resistance_distance
        }
    
    def analyze_volatility(self):
        """Analyze market volatility using ATR"""
        current_atr = self.data['ATR_14'].iloc[-1]
        avg_atr = self.data['ATR_14'].mean()
        
        volatility_ratio = current_atr / avg_atr
        
        if volatility_ratio > 1.5:
            return "High"
        elif volatility_ratio > 1.2:
            return "Elevated"
        else:
            return "Normal"
    
    def generate_signals(self):
        """Generate trading signals based on all criteria"""
        golden_cross, death_cross, ma_aligned = self.analyze_ma_crossovers()
        current_idx = self.data.index[-1]
        prev_idx = self.data.index[-2]
        
        # Check for buy signal (Golden Cross)
        if golden_cross.iloc[-1]:
            volume_strength = self.check_volume_confirmation(current_idx)
            volatility = self.analyze_volatility()
            sr_levels = self.identify_support_resistance()
            
            signal = {
                'type': 'BUY',
                'date': current_idx,
                'price': self.data.loc[current_idx, 'Close'],
                'volume_confirmation': volume_strength,
                'ma_alignment': ma_aligned.iloc[-1],
                'volatility': volatility,
                'support_resistance': sr_levels,
                'rsi': self.data.loc[current_idx, 'RSI_14']
            }
            self.signals.append(signal)
            
        # Check for sell signal (Death Cross)
        elif death_cross.iloc[-1]:
            volume_strength = self.check_volume_confirmation(current_idx)
            volatility = self.analyze_volatility()
            sr_levels = self.identify_support_resistance()
            
            signal = {
                'type': 'SELL',
                'date': current_idx,
                'price': self.data.loc[current_idx, 'Close'],
                'volume_confirmation': volume_strength,
                'ma_alignment': ma_aligned.iloc[-1],
                'volatility': volatility,
                'support_resistance': sr_levels,
                'rsi': self.data.loc[current_idx, 'RSI_14']
            }
            self.signals.append(signal)
    
    def generate_recommendations(self):
        """Generate trading recommendations"""
        if not self.signals:
            self.recommendations.append("No strong signals detected. Maintain current position.")
            return
        
        latest_signal = self.signals[-1]
        
        if latest_signal['type'] == 'BUY':
            rec = self._generate_buy_recommendation(latest_signal)
        else:
            rec = self._generate_sell_recommendation(latest_signal)
        
        self.recommendations.extend(rec)
    
    def _generate_buy_recommendation(self, signal):
        """Generate buy recommendations"""
        recommendations = []
        
        recommendations.append(f"🎯 BUY SIGNAL DETECTED for {self.ticker}")
        recommendations.append(f"Price: ${signal['price']:.2f}")
        
        # Volume analysis
        if signal['volume_confirmation'] in ['Strong', 'Moderate']:
            recommendations.append(f"✅ Volume confirmation: {signal['volume_confirmation']}")
        else:
            recommendations.append(f"⚠️ Weak volume confirmation: {signal['volume_confirmation']}")
        
        # MA alignment
        if signal['ma_alignment']:
            recommendations.append("✅ All MAs aligned (20 > 50 > 200)")
        else:
            recommendations.append("⚠️ MAs not fully aligned")
        
        # Support/Resistance
        sr = signal['support_resistance']
        recommendations.append(f"📊 Support: ${sr['support']:.2f} ({sr['support_distance_pct']:.1f}% below)")
        recommendations.append(f"📊 Resistance: ${sr['resistance']:.2f} ({sr['resistance_distance_pct']:.1f}% above)")
        
        # RSI
        rsi = signal['rsi']
        if rsi < 30:
            recommendations.append(f"📉 RSI: {rsi:.1f} (Oversold - Strong buy signal)")
        elif rsi < 50:
            recommendations.append(f"📈 RSI: {rsi:.1f} (Bullish momentum)")
        else:
            recommendations.append(f"⚠️ RSI: {rsi:.1f} (Monitor for overbought conditions)")
        
        # Entry strategy
        recommendations.append("\n🎯 ENTRY STRATEGY:")
        stop_loss = sr['support'] * 0.95
        target1 = signal['price'] * 1.05
        target2 = sr['resistance']
        
        recommendations.append(f"1. Entry: ${signal['price']:.2f}")
        recommendations.append(f"2. Stop Loss: ${stop_loss:.2f} (Risk: {((signal['price'] - stop_loss)/signal['price']*100):.1f}%)")
        recommendations.append(f"3. Target 1: ${target1:.2f} (Take partial profits)")
        recommendations.append(f"4. Target 2: ${target2:.2f} (Full exit)")
        
        # Position sizing suggestion
        recommendations.append(f"\n💰 Position Size: Consider 2-3% of portfolio")
        
        return recommendations
    
    def _generate_sell_recommendation(self, signal):
        """Generate sell recommendations"""
        recommendations = []
        
        recommendations.append(f"🔻 SELL SIGNAL DETECTED for {self.ticker}")
        recommendations.append(f"Price: ${signal['price']:.2f}")
        
        # Volume analysis
        if signal['volume_confirmation'] in ['Strong', 'Moderate']:
            recommendations.append(f"✅ Volume confirmation: {signal['volume_confirmation']}")
        else:
            recommendations.append(f"⚠️ Weak volume confirmation: {signal['volume_confirmation']}")
        
        # MA alignment
        if not signal['ma_alignment']:
            recommendations.append("✅ MAs confirming downtrend")
        else:
            recommendations.append("⚠️ MAs still somewhat aligned - caution")
        
        # Support/Resistance
        sr = signal['support_resistance']
        recommendations.append(f"📊 Support: ${sr['support']:.2f} ({sr['support_distance_pct']:.1f}% below)")
        recommendations.append(f"📊 Resistance: ${sr['resistance']:.2f} ({sr['resistance_distance_pct']:.1f}% above)")
        
        # RSI
        rsi = signal['rsi']
        if rsi > 70:
            recommendations.append(f"📈 RSI: {rsi:.1f} (Overbought - Strong sell signal)")
        elif rsi > 50:
            recommendations.append(f"📉 RSI: {rsi:.1f} (Bearish momentum)")
        
        # Exit strategy
        recommendations.append("\n🎯 EXIT STRATEGY:")
        
        if sr['support_distance_pct'] < 5:
            recommendations.append("1. Exit immediately - near support break")
            recommendations.append("2. Consider short position if breaks below support")
        else:
            recommendations.append("1. Exit position")
            recommendations.append("2. Set stop at recent resistance")
        
        return recommendations
    
    def analyze(self):
        """Run complete analysis"""
        print(f"\n{'='*60}")
        print(f"ANALYZING: {self.ticker}")
        print(f"PERIOD: {self.period}")
        print(f"DATE: {datetime.now().strftime('%Y-%m-%d %H:%M')}")
        print('='*60)
        
        # Fetch data
        if not self.fetch_data():
            return
        
        # Calculate indicators
        self.calculate_indicators()
        
        # Generate signals
        self.generate_signals()
        
        # Generate recommendations
        self.generate_recommendations()
        
        # Display results
        self.display_results()
    
    def display_results(self):
        """Display analysis results"""
        # Current price and indicators
        current_price = self.data['Close'].iloc[-1]
        ma_20 = self.data['MA_20'].iloc[-1]
        ma_50 = self.data['MA_50'].iloc[-1]
        ma_200 = self.data['MA_200'].iloc[-1]
        
        print(f"\n📈 CURRENT PRICE: ${current_price:.2f}")
        print(f"📊 MOVING AVERAGES:")
        print(f"   20-day MA: ${ma_20:.2f} ({'ABOVE' if current_price > ma_20 else 'BELOW'})")
        print(f"   50-day MA: ${ma_50:.2f} ({'ABOVE' if current_price > ma_50 else 'BELOW'})")
        print(f"   200-day MA: ${ma_200:.2f} ({'ABOVE' if current_price > ma_200 else 'BELOW'})")
        
        # Volume
        volume_ratio = self.data['Volume_Ratio'].iloc[-1]
        print(f"\n📈 VOLUME ANALYSIS:")
        print(f"   Volume Ratio: {volume_ratio:.2f}x (1.0 = average)")
        
        # Support/Resistance
        sr = self.identify_support_resistance()
        print(f"\n🎯 SUPPORT/RESISTANCE:")
        print(f"   Support: ${sr['support']:.2f}")
        print(f"   Resistance: ${sr['resistance']:.2f}")
        print(f"   Distance to Support: {sr['support_distance_pct']:.1f}%")
        print(f"   Distance to Resistance: {sr['resistance_distance_pct']:.1f}%")
        
        # RSI
        rsi = self.data['RSI_14'].iloc[-1]
        print(f"\n📊 MOMENTUM INDICATORS:")
        print(f"   RSI (14): {rsi:.1f}")
        
        # Volatility
        volatility = self.analyze_volatility()
        print(f"   Volatility: {volatility}")
        
        # Display recommendations
        print(f"\n{'='*60}")
        print("RECOMMENDATIONS:")
        print('='*60)
        
        if self.recommendations:
            for rec in self.recommendations:
                print(rec)
        else:
            print("No clear trading signals at this time.")
            print("Consider waiting for:")
            print("1. MA crossover with volume confirmation")
            print("2. Clear break of support/resistance")
            print("3. RSI extreme (>70 or <30)")
        
        print(f"\n{'='*60}")
        print("DISCLAIMER: This is for educational purposes only.")
        print("Not financial advice. Always do your own research.")
        print('='*60)

def get_sp500_tickers():
    """Get S&P 500 tickers"""
    try:
        table = pd.read_html('https://en.wikipedia.org/wiki/List_of_S%26P_500_companies')
        df = table[0]
        return df['Symbol'].tolist()[:50]  # First 50 for testing
    except:
        # Fallback if Wikipedia fails
        return ['AAPL', 'MSFT', 'GOOGL', 'AMZN', 'META', 'TSLA', 'NVDA', 'JPM', 
                'JNJ', 'V', 'PG', 'HD', 'MA', 'DIS', 'ADBE', 'NFLX', 'CRM']

def get_user_tickers():
    """Get tickers from user input"""
    print("\nEnter tickers separated by commas or spaces")
    print("Examples: AAPL MSFT GOOGL  or  AAPL, MSFT, GOOGL")
    print("Enter 'SP500' for S&P 500 stocks")
    print("Enter 'TEST' for test portfolio")
    
    user_input = input("\nEnter tickers: ").strip().upper()
    
    if user_input == 'SP500':
        return get_sp500_tickers()
    elif user_input == 'TEST':
        return ['AAPL', 'MSFT', 'GOOGL', 'AMZN', 'META', 'TSLA', 'NVDA']
    elif ',' in user_input:
        return [t.strip() for t in user_input.split(',')]
    else:
        return user_input.split()

def multi_ticker_main():
    """Main function for multi-ticker analysis"""
    print("=" * 80)
    print("MULTI-TICKER TRADING STRATEGY ANALYZER")
    print("Based on Sean's Strategy")
    print("=" * 80)
    
    # Get tickers
    tickers = get_user_tickers()
    
    if not tickers:
        print("❌ No tickers provided")
        return
    
    print(f"\n📊 Analyzing {len(tickers)} tickers...")
    
    # Initialize analyzer
    analyzer = MultiTickerAnalyzer(period='6mo', max_workers=10)
    
    # Analyze tickers
    results_df = analyzer.analyze_tickers(tickers)
    
    if results_df.empty:
        print("❌ No valid results obtained")
        return
    
    # Display summary
    analyzer.display_summary()
    
    # Display top picks
    analyzer.display_top_picks(n=15)
    
    # Get detailed analysis for top pick
    top_picks = analyzer.get_top_picks(min_score=75, max_results=3)
    if not top_picks.empty:
        print(f"\n🎯 DETAILED ANALYSIS FOR TOP PICK: {top_picks.iloc[0]['ticker']}")
        print("=" * 80)
        
        top_ticker = top_picks.iloc[0]['ticker']
        detailed_analyzer = TradingStrategyAnalyzer(top_ticker, '6mo')
        detailed_analyzer.analyze()
    
    # Export option
    export = input("\n📤 Export results to CSV? (y/n): ").strip().lower()
    if export == 'y':
        analyzer.export_results()
    
    print("\n" + "=" * 80)
    print("ANALYSIS COMPLETE!")
    print("=" * 80)

def single_ticker_main():
    """Original single ticker analysis"""
    print("TRADING STRATEGY ANALYZER")
    print("Based on: https://x.com/SRxTrades/status/1997755891270258794")
    print("\nStrategy Components:")
    print("1. MA Crossovers (20/50/200)")
    print("2. Volume Confirmation")
    print("3. Support/Resistance Levels")
    print("4. RSI Momentum")
    print("5. Volatility Analysis")
    
    # Get user input
    ticker = input("\nEnter stock ticker (e.g., AAPL, TSLA, SPY): ").strip()
    period = input("Enter analysis period (default: 6mo): ").strip() or "6mo"
    
    # Create analyzer and run analysis
    analyzer = TradingStrategyAnalyzer(ticker, period)
    analyzer.analyze()
    
    # Option to save results
    save = input("\nSave analysis to file? (y/n): ").strip().lower()
    if save == 'y':
        filename = f"{ticker}_analysis_{datetime.now().strftime('%Y%m%d_%H%M')}.txt"
        with open(filename, 'w') as f:
            f.write(f"Ticker: {ticker}\n")
            f.write(f"Date: {datetime.now()}\n")
            f.write("\nRecommendations:\n")
            for rec in analyzer.recommendations:
                f.write(f"{rec}\n")
        print(f"Analysis saved to {filename}")

if __name__ == "__main__":
    print("=" * 80)
    print("SELECT ANALYSIS MODE:")
    print("1. Single Ticker Analysis")
    print("2. Multi-Ticker Scanner")
    print("=" * 80)
    
    choice = input("\nEnter choice (1 or 2): ").strip()
    
    if choice == '1':
        single_ticker_main()
    elif choice == '2':
        multi_ticker_main()
    else:
        print("Invalid choice. Running multi-ticker scanner by default...")
        multi_ticker_main()
