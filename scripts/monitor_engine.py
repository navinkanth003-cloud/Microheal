import time
import pandas as pd
import joblib
import sys
import os
import threading
import shap
import numpy as np
from datetime import datetime, timedelta, timezone

# Add parent directory to path
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
from data.prometheus_client import PrometheusClient
from data.kafka_client import KafkaTelemetryConsumer
from features.graph_features import build_graph_features, build_centrality_features

class MonitorEngine:
    def __init__(self, source_type='mock', config=None):
        self.source_type = source_type
        self.config = config or {}
        self.running = False
        self.data_buffer = pd.DataFrame()
        self.latest_risks = []
        self.lock = threading.Lock()
        
        # Load Model & Explainer
        try:
            model_path = os.path.join(os.path.dirname(__file__), '../notebooks/xgb_model.joblib')
            feature_cols_path = os.path.join(os.path.dirname(__file__), '../notebooks/model_features.joblib')
            explainer_path = os.path.join(os.path.dirname(__file__), '../notebooks/shap_explainer.joblib')
            
            self.model = joblib.load(model_path)
            self.feature_cols = joblib.load(feature_cols_path)
            self.explainer = joblib.load(explainer_path)
            print("Model and SHAP explainer loaded successfully.")
        except FileNotFoundError:
            print("Error: Model or Explainer not found. Train it first.")
            self.model = None

        # Initialize Client
        if self.source_type == 'prometheus':
            url = self.config.get('url', 'http://localhost:9090')
            self.client = PrometheusClient(url=url, mock=False)
        elif self.source_type == 'kafka':
            topic = self.config.get('topic', 'telemetry')
            self.client = KafkaTelemetryConsumer(topic=topic, mock=False)
        else: # Mock
            # Use Prometheus Client in Mock mode as default generator
            self.client = PrometheusClient(mock=True)

    def start(self):
        self.running = True
        self.thread = threading.Thread(target=self._run_loop)
        self.thread.daemon = True
        self.thread.start()

    def stop(self):
        self.running = False
        if hasattr(self, 'thread'):
            self.thread.join(timeout=1.0)

    def get_data(self):
        with self.lock:
            return self.data_buffer.copy()

    def get_risks(self):
        with self.lock:
            return list(self.latest_risks)

    def _run_loop(self):
        print(f"Starting Monitor Engine ({self.source_type})...")
        while self.running:
            try:
                new_data = pd.DataFrame()
                
                if self.source_type == 'kafka':
                    # Kafka Consumer Logic
                    messages = self.client.consume_messages()
                    if messages:
                        new_data = pd.DataFrame(messages)
                        new_data['timestamp'] = pd.to_datetime(new_data['timestamp'])
                elif self.source_type == 'file':
                    # File Ingestion Logic (One-shot load for simplicity)
                    if self.data_buffer.empty: # Only load once
                        file_path = self.config.get('file_path')
                        if file_path and os.path.exists(file_path):
                            try:
                                if file_path.endswith('.parquet'):
                                    df = pd.read_parquet(file_path)
                                else:
                                    # Assume CSV for other types
                                    df = pd.read_csv(file_path)
                                
                                if 'timestamp' in df.columns:
                                    df['timestamp'] = pd.to_datetime(df['timestamp'])
                                    # Time Shift: Move data so it ends NOW
                                    now = datetime.now(timezone.utc)
                                    if df['timestamp'].dt.tz is None:
                                        df['timestamp'] = df['timestamp'].dt.tz_localize(timezone.utc)
                                        
                                    max_ts = df['timestamp'].max()
                                    time_shift = now - max_ts
                                    df['timestamp'] = df['timestamp'] + time_shift
                                    
                                    new_data = df
                            except Exception as e:
                                print(f"Error reading file: {e}")
                else:
                    # Polling Logic (Prometheus/Mock)
                    now = datetime.now(timezone.utc)
                    start_time = now - timedelta(seconds=10) # Fetch small chunk
                    
                    # Fetch metrics (Simplified for demo: reusing mock fetch logic)
                    # In real app, we'd fetch specific queries based on config
                    df_p95 = self.client.fetch_range("p95_latency", start_time, now, step='5s')
                    if not df_p95.empty:
                        df_p95 = df_p95.rename(columns={'value': 'p95_latency_ms'})
                        # Add dummy columns for mock
                        df_p95['p50_latency_ms'] = df_p95['p95_latency_ms'] * 0.5
                        df_p95['error_rate'] = 0.01
                        df_p95['rps'] = 50.0
                        df_p95['cpu_percent'] = 40.0
                        df_p95['heap_mb'] = 500.0
                        new_data = df_p95

                if not new_data.empty:
                    with self.lock:
                        # Append to buffer
                        self.data_buffer = pd.concat([self.data_buffer, new_data], ignore_index=True)
                        
                        # Ensure timestamp is tz-aware
                        if self.data_buffer['timestamp'].dt.tz is None:
                             self.data_buffer['timestamp'] = self.data_buffer['timestamp'].dt.tz_localize(timezone.utc)
                        
                        # Keep last 10 mins
                        cutoff = datetime.now(timezone.utc) - timedelta(minutes=10)
                        self.data_buffer = self.data_buffer[self.data_buffer['timestamp'] > cutoff]
                        
                        # Analyze
                        self._analyze_buffer()
                        
            except Exception as e:
                print(f"Error in monitor loop: {e}")
                import traceback
                traceback.print_exc()
                
            time.sleep(2)

    def _analyze_buffer(self):
        if self.model is None or self.data_buffer.empty:
            return

        # Only analyze if we have enough data (e.g. > 10 rows)
        if len(self.data_buffer) < 10:
            return

        risks = []
        
        # We need to rebuild features exactly as in training
        # 1. Basic Aggregations
        df = self.data_buffer.copy()
        df['timestamp'] = pd.to_datetime(df['timestamp']) # Ensure datetime
        df = df.set_index('timestamp').sort_index()
        
        # Ensure numeric
        if 'duration_ms' not in df.columns:
             # Mock data might have different names, map them
             if 'p95_latency_ms' in df.columns:
                 df['duration_ms'] = df['p95_latency_ms']
        
        df['duration_ms'] = pd.to_numeric(df['duration_ms'], errors='coerce')
        
        if 'status' in df.columns:
            df['is_error'] = (df['status'] == 'error').astype(int)
        else:
            df['is_error'] = 0
        
        agg_funcs = {
            'duration_ms': ['mean', 'max', 'std'],
            'is_error': ['mean']
        }
        
        cols_to_agg = ['duration_ms', 'is_error']
        rolling_stats = df.groupby('service')[cols_to_agg].rolling('5min').agg(agg_funcs)
        rolling_stats.columns = ['_'.join(col).strip() for col in rolling_stats.columns.values]
        rolling_stats = rolling_stats.reset_index()
        rolling_stats = rolling_stats.rename(columns={'is_error_mean': 'error_rate'})
        
        # 2. Graph Features
        # Note: In real streaming, we'd maintain state. Here we rebuild from buffer.
        # We need 'trace_id', 'span_id', 'parent_span_id' for graph features.
        # If we are in Mock mode (Prometheus), we might not have these.
        # If we are in File mode (Parquet), we do.
        
        if 'trace_id' in self.data_buffer.columns:
            downstream_features = build_graph_features(self.data_buffer)
            
            full_df = pd.merge_asof(
                rolling_stats.sort_values('timestamp'),
                downstream_features.sort_values('timestamp'),
                on='timestamp',
                by='service',
                direction='backward',
                tolerance=pd.Timedelta('1min')
            )
            
            centrality = build_centrality_features(self.data_buffer)
            full_df = pd.merge(full_df, centrality, on='service', how='left')
        else:
            # Fallback for Mock/Prometheus without traces
            full_df = rolling_stats
            # Add dummy graph features
            for col in self.feature_cols:
                if col not in full_df.columns:
                    full_df[col] = 0.0

        full_df = full_df.fillna(0)
        
        # Predict for latest timestamp per service
        services = full_df['service'].unique()
        
        for svc in services:
            svc_df = full_df[full_df.service == svc]
            if svc_df.empty:
                continue
                
            latest = svc_df.iloc[-1:]
            
            # Ensure columns match model
            # Add missing cols
            for col in self.feature_cols:
                if col not in latest.columns:
                    latest[col] = 0.0
            
            X_input = latest[self.feature_cols]
            prob = self.model.predict_proba(X_input)[0, 1]
            
            # RCA with SHAP
            rca_explanation = []
            if prob > 0.5: # Only explain if risk is high
                shap_values = self.explainer.shap_values(X_input)
                # Get top 3 features
                # shap_values is list of arrays (one for each class) or array?
                # TreeExplainer for binary usually returns array
                if isinstance(shap_values, list):
                    vals = shap_values[1][0] # Class 1
                else:
                    vals = shap_values[0]
                
                feature_importance = pd.DataFrame({
                    'feature': self.feature_cols,
                    'shap_value': vals
                }).sort_values('shap_value', ascending=False)
                
                top_features = feature_importance.head(3)
                rca_explanation = top_features.to_dict('records')

            risks.append({
                'timestamp': latest['timestamp'].values[0],
                'service': svc,
                'endpoint': 'all', # Simplified
                'p95_latency': latest['duration_ms_mean'].values[0] if 'duration_ms_mean' in latest else 0,
                'risk_score': prob,
                'rca': rca_explanation
            })
        
        self.latest_risks = risks
