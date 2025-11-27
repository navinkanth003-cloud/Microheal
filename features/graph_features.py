import pandas as pd
import networkx as nx
import numpy as np

def build_graph_features(df):
    """
    Extracts graph-based features from trace data.
    df: DataFrame containing spans with [trace_id, span_id, parent_span_id, service, duration_ms, status]
    """
    print("Building graph features...")
    
    # 1. Reconstruct Call Graph Topology (Static or Dynamic)
    # For dynamic, we'd look at parent-child relationships in the window.
    # Let's build a static map from the data for simplicity of this MVP
    
    edges = df[df['parent_span_id'].notna()][['parent_span_id', 'span_id', 'trace_id']]
    # Join to get service names
    spans = df[['span_id', 'service', 'duration_ms', 'end_time']].set_index('span_id')
    
    # We need to join edges with spans to get parent_service -> child_service
    # This is expensive on raw spans. 
    # Better approach: Aggregate by trace first?
    
    # Let's focus on "Service Level" features aggregated over time windows.
    # Feature: "Average Latency of Downstream Services"
    
    # We need a map of Service -> Downstream Services
    # We can infer this from the data
    
    # Join child to parent to find (Parent Service, Child Service) tuples
    # parent_span_id is in the child row.
    
    # Self join
    df_parents = df[['span_id', 'service']].rename(columns={'span_id': 'parent_span_id', 'service': 'parent_service'})
    df_children = df[['parent_span_id', 'service', 'duration_ms', 'end_time', 'trace_id']]
    
    # Inner join to find calls
    calls = pd.merge(df_children, df_parents, on='parent_span_id', how='inner')
    
    # calls has: [parent_service, service (child), duration_ms (child), end_time]
    
    # Now we can aggregate this by (parent_service, window)
    # For each parent service, what is the average duration of its children?
    
    calls['timestamp'] = pd.to_datetime(calls['end_time'])
    calls = calls.set_index('timestamp').sort_index()
    
    # Rolling aggregate of child latency, grouped by parent service
    # We want: For 'Order', what is the p95 of 'Payment' and 'Shipping' combined?
    
    # Group by parent_service
    # But we also want to know WHICH child is slow.
    # So maybe features like: "max_child_latency", "mean_child_latency"
    
    agg_funcs = {'duration_ms': ['mean', 'max', 'std']}
    
    # We need to resample/rolling by parent_service
    # This gives us "Downstream Health" for each service
    
    downstream_stats = calls.groupby('parent_service').rolling('5min')['duration_ms'].agg(['mean', 'max']).reset_index()
    
    # Rename columns
    downstream_stats.columns = ['service', 'timestamp', 'downstream_latency_mean', 'downstream_latency_max']
    
    return downstream_stats

def build_centrality_features(df):
    # Build a service dependency graph
    # Nodes: Services
    # Edges: Calls (weighted by volume)
    
    # 1. Identify edges
    df_parents = df[['span_id', 'service']].rename(columns={'span_id': 'parent_span_id', 'service': 'parent_service'})
    df_children = df[['parent_span_id', 'service']].dropna()
    
    edges = pd.merge(df_children, df_parents, on='parent_span_id', how='inner')
    edge_counts = edges.groupby(['parent_service', 'service']).size().reset_index(name='count')
    
    G = nx.DiGraph()
    for _, row in edge_counts.iterrows():
        G.add_edge(row['parent_service'], row['service'], weight=row['count'])
        
    # Calculate Centrality
    pagerank = nx.pagerank(G, weight='weight')
    betweenness = nx.betweenness_centrality(G, weight='weight')
    
    # Convert to DataFrame
    features = []
    for svc in G.nodes():
        features.append({
            'service': svc,
            'pagerank': pagerank.get(svc, 0),
            'betweenness': betweenness.get(svc, 0)
        })
        
    return pd.DataFrame(features)
