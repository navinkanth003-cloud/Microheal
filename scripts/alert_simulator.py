import pandas as pd
import joblib
import time
import sys
import os
import numpy as np

# Add parent directory to path
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
from features.feature_builder import build_rolling_features

def simulate_alerts():
    print("Loading model...")
    try:
        model_path = os.path.join(os.path.dirname(__file__), '../notebooks/xgb_model.joblib')
        features_path = os.path.join(os.path.dirname(__file__), '../notebooks/model_features.joblib')
        model = joblib.load(model_path)
        feature_cols = joblib.load(features_path)
    except FileNotFoundError:
        print("Error: Model not found. Run notebooks/train_xgb.py first.")
        return

    print("Loading data stream...")
    try:
        data_path = os.path.join(os.path.dirname(__file__), '../data/synthetic_telemetry.parquet')
        df = pd.read_parquet(data_path)
    except FileNotFoundError:
        print("Error: Data not found.")
        return
        
    # Simulate streaming: iterate through time windows
    # For demo, we'll just take a slice of data and process it window by window
    
    services = df['service'].unique()
    print("Starting alert simulation (press Ctrl+C to stop)...")
    
    # Group by timestamp to simulate incoming batches
    timestamps = df['timestamp'].unique()
    timestamps = np.sort(timestamps)
    
    # We need enough history for rolling features (5 mins)
    # Start from 10th minute
    start_idx = 60 # 10 mins * 6 samples/min
    
    for i in range(start_idx, len(timestamps), 6): # Process every minute
        current_time = timestamps[i]
        
        # Get data up to current time
        # In real system, this would be a window from stream
        # Here we slice the historical dataframe
        
        # We need the last 5 minutes of data to calculate features
        # 5 mins = 300 seconds. 
        # But our build_rolling_features takes the whole df and rolls.
        # For efficiency in simulation, let's just pass the relevant slice.
        
        # Optimization: Just use the pre-calculated features if we had them, 
        # but here we simulate "raw data -> features -> inference"
        
        # Let's look at the last 10 minutes of data
        window_start = current_time - pd.Timedelta(minutes=10)
        window_df = df[(df.timestamp >= window_start) & (df.timestamp <= current_time)]
        
        alerts = []
        
        for svc in services:
            endpoints = window_df[window_df.service==svc]['endpoint'].unique()
            for ep in endpoints:
                # Build features
                feats = build_rolling_features(window_df, svc, ep)
                
                if feats.empty:
                    continue
                    
                # Take the last row (current state)
                latest = feats.iloc[-1:]
                
                # Prepare input
                X_input = latest[feature_cols]
                
                # Predict
                prob = model.predict_proba(X_input)[0, 1]
                
                # Debug: print probability if it's non-trivial
                current_p95 = latest['p95_latency_ms_mean'].values[0]
                if prob > 0.1 or current_p95 > 200:
                    print(f"DEBUG: {svc} {ep} p95={current_p95:.1f}ms prob={prob:.4f}")
                
                if prob > 0.5: # Lowered threshold for demo
                    alerts.append(f"ALERT: High bottleneck risk ({prob:.2f}) for {svc} {ep} at {current_time}")
        
        if alerts:
            print("\n".join(alerts))
        else:
            print(f"[{current_time}] System healthy...")
            
        time.sleep(0.5) # Speed up simulation

if __name__ == '__main__':
    simulate_alerts()
