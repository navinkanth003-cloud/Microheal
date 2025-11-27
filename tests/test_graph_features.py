import sys
import os
import pandas as pd

# Add parent directory to path
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
from features.graph_features import build_graph_features, build_centrality_features

def test_features():
    print("Loading data...")
    data_path = os.path.join(os.path.dirname(__file__), '../data/synthetic_telemetry.parquet')
    if not os.path.exists(data_path):
        print("Data not found!")
        return

    df = pd.read_parquet(data_path)
    print(f"Loaded {len(df)} spans.")
    
    print("Testing build_graph_features...")
    downstream = build_graph_features(df)
    print("Downstream features head:")
    print(downstream.head())
    
    print("Testing build_centrality_features...")
    centrality = build_centrality_features(df)
    print("Centrality features:")
    print(centrality)
    
    print("Success!")

if __name__ == "__main__":
    test_features()
