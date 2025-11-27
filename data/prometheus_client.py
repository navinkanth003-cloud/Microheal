import requests
import pandas as pd
import numpy as np
from datetime import datetime, timedelta, timezone
import time

class PrometheusClient:
    def __init__(self, url="http://localhost:9090", mock=False):
        self.url = url
        self.mock = mock
        
    def fetch_range(self, query, start_time, end_time, step='10s'):
        """
        Fetch metric history (range vector).
        Returns a DataFrame with columns [timestamp, value, service, endpoint]
        """
        if self.mock:
            return self._mock_fetch(query, start_time, end_time, step)
            
        try:
            response = requests.get(f"{self.url}/api/v1/query_range", params={
                'query': query,
                'start': start_time.timestamp(),
                'end': end_time.timestamp(),
                'step': step
            })
            response.raise_for_status()
            data = response.json()['data']['result']
            return self._parse_response(data)
        except Exception as e:
            print(f"Error fetching from Prometheus: {e}")
            return pd.DataFrame()

    def _parse_response(self, results):
        rows = []
        for res in results:
            metric = res['metric']
            # Assume metric labels have 'service' and 'uri' (endpoint)
            service = metric.get('service', 'unknown')
            endpoint = metric.get('uri', metric.get('path', 'unknown'))
            
            for val in res['values']:
                # val is [timestamp, "value"]
                rows.append({
                    'timestamp': datetime.fromtimestamp(val[0], timezone.utc),
                    'value': float(val[1]),
                    'service': service,
                    'endpoint': endpoint
                })
        return pd.DataFrame(rows)

    def _mock_fetch(self, query, start_time, end_time, step):
        """
        Generate synthetic data mimicking a Prometheus response.
        """
        # Determine what metric we are simulating based on the query string
        metric_type = 'p95'
        if 'error' in query: metric_type = 'error'
        elif 'rate' in query: metric_type = 'rps'
        elif 'cpu' in query: metric_type = 'cpu'
        
        # Generate time range
        # step is string like '10s'
        step_seconds = int(step.replace('s', ''))
        total_seconds = int((end_time - start_time).total_seconds())
        timestamps = [start_time + timedelta(seconds=i) for i in range(0, total_seconds, step_seconds)]
        
        rows = []
        services = ["auth", "payment"] # Simulating just 2 for brevity
        endpoints = {"auth": ["/login"], "payment": ["/pay"]}
        
        for t in timestamps:
            for svc in services:
                for ep in endpoints[svc]:
                    # Generate value similar to gen_synthetic_telemetry
                    val = 0
                    if metric_type == 'p95':
                        base = 120 if svc == 'auth' else 250
                        noise = np.random.normal(0, 10)
                        # Occasional spike
                        spike = np.random.uniform(200, 500) if np.random.random() < 0.05 else 0
                        val = base + noise + spike
                    elif metric_type == 'error':
                        val = np.random.beta(1, 200)
                    elif metric_type == 'rps':
                        val = 50 + np.random.normal(0, 5)
                    elif metric_type == 'cpu':
                        val = 40 + np.random.normal(0, 5)
                        
                    rows.append({
                        'timestamp': t,
                        'value': float(val),
                        'service': svc,
                        'endpoint': ep
                    })
                    
        return pd.DataFrame(rows)
