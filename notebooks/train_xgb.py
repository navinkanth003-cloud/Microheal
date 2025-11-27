import pandas as pd
import numpy as np
import joblib
import xgboost as xgb
import shap
from sklearn.model_selection import TimeSeriesSplit
from sklearn.metrics import precision_score, recall_score, roc_auc_score
import sys
import os
import logging

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

# Add parent directory to path
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
from features.graph_features import build_graph_features, build_centrality_features

def train_model():
    logging.info("Loading data...")
    try:
        data_path = os.path.join(os.path.dirname(__file__), '../data/synthetic_telemetry.parquet')
        df = pd.read_parquet(data_path)
    except FileNotFoundError:
        logging.error(f"Error: {data_path} not found. Run data/gen_synthetic_telemetry.py first.")
        return

    logging.info("Building features...")
    
    # 1. Basic Aggregations (Self-Latency)
    # Group by service, window
    df['timestamp'] = pd.to_datetime(df['end_time'])
    df = df.set_index('timestamp').sort_index()
    
    # Ensure numeric
    df['duration_ms'] = pd.to_numeric(df['duration_ms'], errors='coerce')
    
    # Create numeric error column for easier rolling
    df['is_error'] = (df['status'] == 'error').astype(int)
    
    # Aggregate by service
    agg_funcs = {
        'duration_ms': ['mean', 'max', 'std'],
        'is_error': ['mean']
    }
    
    # Rolling 5 min
    # Note: We must select the columns we want to aggregate to avoid "No numeric types" error if df has other object cols
    cols_to_agg = ['duration_ms', 'is_error']
    rolling_stats = df.groupby('service')[cols_to_agg].rolling('5min').agg(agg_funcs)
    
    # Flatten columns
    rolling_stats.columns = ['_'.join(col).strip() for col in rolling_stats.columns.values]
    rolling_stats = rolling_stats.reset_index()
    
    # Rename is_error_mean -> error_rate
    rolling_stats = rolling_stats.rename(columns={'is_error_mean': 'error_rate'})
    
    # 2. Graph Features (Downstream Latency)
    # We need to pass the raw df (with trace_ids) to build_graph_features
    # Note: build_graph_features returns a dataframe with [service, timestamp, downstream_latency_mean, ...]
    # But it aggregates differently. Let's assume it returns compatible time-indexed data.
    
    # For simplicity in this script, let's re-implement a simple join here or call the function if it supported rolling alignment.
    # The function 'build_graph_features' in our previous step did exactly this.
    
    downstream_features = build_graph_features(df.reset_index())
    
    # Merge rolling stats with downstream features
    # We need to merge on service and timestamp (nearest)
    
    full_df = pd.merge_asof(
        rolling_stats.sort_values('timestamp'),
        downstream_features.sort_values('timestamp'),
        on='timestamp',
        by='service',
        direction='backward',
        tolerance=pd.Timedelta('1min')
    )
    
    # 3. Centrality Features (Static per service)
    centrality = build_centrality_features(df.reset_index())
    full_df = pd.merge(full_df, centrality, on='service', how='left')
    
    # Fill NaNs
    full_df = full_df.fillna(0)
    
    # Labeling: Predict bottleneck in next 10 mins
    # Target: Future p95 > 200ms OR error_rate > 0.05
    
    indexer = pd.api.indexers.FixedForwardWindowIndexer(window_size=60) # Approx 10 mins if 10s freq? 
    # Wait, our data is event based, not fixed freq.
    # We should resample to fixed freq for training to be clean.
    
    logging.info("Resampling to 10s frequency...")
    # Resample by service
    resampled = full_df.set_index('timestamp').groupby('service').resample('10s').mean().ffill().reset_index()
    
    # Now we can use rolling lookahead
    resampled['future_max_p95'] = resampled.groupby('service')['duration_ms_max'].rolling(window=60).max().shift(-60).reset_index(0, drop=True)
    
    resampled['target'] = ((resampled['future_max_p95'] > 300)).astype(int)
    
    # Drop NaNs from lookahead
    resampled = resampled.dropna()
    
    # Features
    feature_cols = [c for c in resampled.columns if c not in ['service', 'timestamp', 'future_max_p95', 'target']]
    
    X = resampled[feature_cols]
    y = resampled['target']
    
    logging.info(f"Training data shape: {X.shape}")
    logging.info(f"Target distribution:\n{y.value_counts(normalize=True)}")
    
    if len(y.unique()) < 2:
        logging.error("Target variable has only one class. Cannot train model.")
        return

    # Train-test split
    split_idx = int(len(X) * 0.8)
    X_train, X_test = X.iloc[:split_idx], X.iloc[split_idx:]
    y_train, y_test = y.iloc[:split_idx], y.iloc[split_idx:]
    
    # Train XGBoost
    model = xgb.XGBClassifier(n_estimators=100, max_depth=5, learning_rate=0.1, eval_metric='logloss')
    model.fit(X_train, y_train)
    
    # Evaluate
    preds = model.predict(X_test)
    probs = model.predict_proba(X_test)[:, 1]
    
    logging.info("Evaluation Results:")
    logging.info(f"Precision: {precision_score(y_test, preds):.4f}")
    logging.info(f"Recall: {recall_score(y_test, preds):.4f}")
    logging.info(f"ROC-AUC: {roc_auc_score(y_test, probs):.4f}")
    
    # Save model
    model_path = os.path.join(os.path.dirname(__file__), 'xgb_model.joblib')
    joblib.dump(model, model_path)
    logging.info(f"Model saved to {model_path}")
    
    # Save feature names
    features_path = os.path.join(os.path.dirname(__file__), 'model_features.joblib')
    joblib.dump(feature_cols, features_path)
    
    # Explainability (SHAP)
    logging.info("Calculating SHAP values for Root Cause Analysis...")
    explainer = shap.TreeExplainer(model)
    
    # Calculate SHAP for a subset of test data (for speed)
    shap_values = explainer.shap_values(X_test.iloc[:100])
    
    # We can save the explainer for real-time RCA
    explainer_path = os.path.join(os.path.dirname(__file__), 'shap_explainer.joblib')
    joblib.dump(explainer, explainer_path)
    logging.info(f"SHAP explainer saved to {explainer_path}")
    
    # Print top features for a positive prediction
    positive_indices = np.where(preds[:100] == 1)[0]
    if len(positive_indices) > 0:
        idx = positive_indices[0]
        logging.info(f"Example RCA for Alert at index {idx}:")
        shap_val = shap_values[idx]
        # Sort features by contribution
        feature_importance = pd.DataFrame({
            'feature': feature_cols,
            'shap_value': shap_val
        }).sort_values('shap_value', ascending=False)
        
        logging.info(feature_importance.head(5))

if __name__ == '__main__':
    train_model()
