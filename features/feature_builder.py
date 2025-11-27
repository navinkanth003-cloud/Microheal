import pandas as pd

AGG_FUNCS = {
    'p95_latency_ms': ['mean','std','max','min'],
    'p50_latency_ms': ['mean','std'],
    'rps': ['sum','mean'],
    'error_rate': ['mean','max'],
    'cpu_percent': ['mean','max'],
}


def build_rolling_features(df, service, endpoint, window_minutes=5, freq_seconds=10):
    # df has timestamp, service, endpoint, and metrics
    subset = df[(df.service==service) & (df.endpoint==endpoint)].copy()
    subset = subset.set_index('timestamp').sort_index()
    res = subset.rolling(f'{window_minutes}min').agg(AGG_FUNCS)
    # flatten columns
    res.columns = ['_'.join(col).strip() for col in res.columns.values]
    res = res.reset_index()
    # compute deltas
    for c in ['p95_latency_ms_mean','p95_latency_ms_max']:
        res[c+'_delta_5m'] = res[c] - res[c].shift(1)
    return res
