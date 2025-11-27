import time
import pandas as pd
import joblib
import sys
import os
from datetime import datetime, timedelta, timezone

# Add parent directory to path
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
from data.kafka_client import KafkaTelemetryConsumer
from features.feature_builder import build_rolling_features

def monitor_kafka_stream():
    print("Initializing Kafka Monitor...")
    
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

    # Initialize Kafka Consumer (Mock Mode for now)
    # In production: consumer = KafkaTelemetryConsumer(topic='telemetry', mock=False)
    consumer = KafkaTelemetryConsumer(topic='telemetry', mock=True)
    
    # Buffer to hold recent history for rolling windows
    # We need at least 5 minutes of history
    history_buffer = pd.DataFrame()
    
    print("Starting Kafka monitoring loop (Ctrl+C to stop)...")
    
    while True:
        # 1. Consume messages
        messages = consumer.consume_messages()
        
        if messages:
            # Convert to DataFrame
            new_df = pd.DataFrame(messages)
            
            # Robustness: Ensure p50_latency_ms exists
            if 'p50_latency_ms' not in new_df.columns and 'p95_latency_ms' in new_df.columns:
                new_df['p50_latency_ms'] = new_df['p95_latency_ms'] * 0.5
                
            # Ensure timestamp is datetime
            new_df['timestamp'] = pd.to_datetime(new_df['timestamp'])
            
            # Append to buffer
            history_buffer = pd.concat([history_buffer, new_df], ignore_index=True)
            
            # Keep only last 10 minutes in buffer
            cutoff = datetime.now(timezone.utc) - timedelta(minutes=10)
            # Ensure buffer timestamp is tz-aware if new_df is
            if history_buffer['timestamp'].dt.tz is None:
                 history_buffer['timestamp'] = history_buffer['timestamp'].dt.tz_localize(timezone.utc)
                 
            history_buffer = history_buffer[history_buffer['timestamp'] > cutoff]
            
            print(f"Received {len(messages)} events. Buffer size: {len(history_buffer)}")
            
            # 2. Process and Predict (if we have enough data)
            if len(history_buffer) > 10: # Arbitrary minimum
                services = history_buffer['service'].unique()
                
                for svc in services:
                    endpoints = history_buffer[history_buffer.service==svc]['endpoint'].unique()
                    for ep in endpoints:
                        # Build features
                        feats = build_rolling_features(history_buffer, svc, ep)
                        
                        if feats.empty:
                            continue
                        
                        # Get latest prediction
                        latest = feats.iloc[-1:]
                        X_input = latest[feature_cols]
                        
                        prob = model.predict_proba(X_input)[0, 1]
                        
                        # Debug output
                        current_p95 = latest['p95_latency_ms_mean'].values[0]
                        if prob > 0.1 or current_p95 > 200:
                             print(f"[{datetime.now().strftime('%H:%M:%S')}] {svc} {ep} | p95={current_p95:.1f}ms | Risk={prob:.4f}")
                        
                        if prob > 0.5:
                            print(f"!!! ALERT !!! High Bottleneck Risk for {svc} {ep}")
        
        # Sleep briefly to avoid tight loop
        time.sleep(1)

if __name__ == '__main__':
    monitor_kafka_stream()
