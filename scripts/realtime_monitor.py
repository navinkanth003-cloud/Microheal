import time
import pandas as pd
import joblib
import sys
import os
from datetime import datetime, timedelta, timezone

# Add parent directory to path
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
from data.prometheus_client import PrometheusClient
from features.feature_builder import build_rolling_features

def monitor_loop():
    print("Initializing Real-time Monitor...")
    
    # Load Model
    try:
        model_path = os.path.join(os.path.dirname(__file__), '../notebooks/xgb_model.joblib')
        feature_cols_path = os.path.join(os.path.dirname(__file__), '../notebooks/model_features.joblib')
        model = joblib.load(model_path)
        feature_cols = joblib.load(feature_cols_path)
        print("Model loaded successfully.")
    except FileNotFoundError:
        print("Error: Model not found. Train it first.")
        return

    # Initialize Prometheus Client (Mock Mode)
    prom = PrometheusClient(mock=True)
    
    print("Starting monitoring loop (Ctrl+C to stop)...")
    
    while True:
        now = datetime.now(timezone.utc)
        # Fetch last 10 minutes of data to ensure we have enough for rolling windows
        start_time = now - timedelta(minutes=10)
        
        # Fetch metrics (Mocking separate queries for each metric type)
        # In real life, these would be PromQL queries like 'http_server_requests_seconds_max'
        df_p95 = prom.fetch_range("p95_latency", start_time, now)
        df_p95 = df_p95.rename(columns={'value': 'p95_latency_ms'})
        
        df_err = prom.fetch_range("error_rate", start_time, now)
        df_err = df_err.rename(columns={'value': 'error_rate'})
        
        # Merge metrics
        # (Simplified merging for prototype)
        if df_p95.empty or df_err.empty:
            print("No data fetched, retrying...")
            time.sleep(5)
            continue
            
        # Merge on timestamp, service, endpoint
        # Note: In real world, timestamps might not align perfectly, requiring 'merge_asof'
        df = pd.merge(df_p95, df_err, on=['timestamp', 'service', 'endpoint'], how='inner')
        
        # Add dummy columns for other features if missing from mock
        df['p50_latency_ms'] = df['p95_latency_ms'] * 0.5
        df['rps'] = 50.0
        df['cpu_percent'] = 40.0
        df['heap_mb'] = 500.0
        
        # Process each service/endpoint
        services = df['service'].unique()
        
        for svc in services:
            endpoints = df[df.service==svc]['endpoint'].unique()
            for ep in endpoints:
                # Build features
                feats = build_rolling_features(df, svc, ep)
                
                if feats.empty:
                    continue
                
                # Get latest prediction
                latest = feats.iloc[-1:]
                X_input = latest[feature_cols]
                
                prob = model.predict_proba(X_input)[0, 1]
                
                # Debug output
                current_p95 = latest['p95_latency_ms_mean'].values[0]
                if prob > 0.1 or current_p95 > 200:
                     print(f"[{now.strftime('%H:%M:%S')}] {svc} {ep} | p95={current_p95:.1f}ms | Risk={prob:.4f}")
                
                if prob > 0.5:
                    print(f"!!! ALERT !!! High Bottleneck Risk for {svc} {ep}")

        # Wait for next scrape interval
        time.sleep(5)

if __name__ == '__main__':
    monitor_loop()
