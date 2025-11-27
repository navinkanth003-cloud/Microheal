import numpy as np
import pandas as pd
import uuid
from datetime import datetime, timedelta, timezone
import os

# Define the Call Graph: Key calls Value
# Gateway -> Auth
# Gateway -> Order -> Payment
# Gateway -> Order -> Shipping
# Gateway -> Catalog
DEPENDENCIES = {
    "gateway": ["auth", "order", "catalog"],
    "auth": [],
    "order": ["payment", "shipping"],
    "catalog": [],
    "payment": [],
    "shipping": []
}

SERVICES = list(DEPENDENCIES.keys()) + [s for deps in DEPENDENCIES.values() for s in deps]
SERVICES = list(set(SERVICES))

def get_base_latency(service, t_idx):
    # Base latency in ms
    base = {
        "gateway": 20, "auth": 50, "order": 100, 
        "catalog": 80, "payment": 200, "shipping": 150
    }
    
    # Diurnal pattern
    secs = (t_idx.hour*3600 + t_idx.minute*60 + t_idx.second)
    diurnal = 10 * np.sin(2*np.pi*secs/86400)
    
    noise = np.random.normal(0, 5)
    return max(5, base.get(service, 50) + diurnal + noise)

def inject_root_cause(service, t_idx):
    # Simulate a root cause failure in 'payment' service
    # Every hour, for 15 minutes, Payment DB locks up -> high latency
    if service == "payment":
        if 10 <= t_idx.minute <= 25:
            # Massive spike
            return np.random.uniform(500, 2000)
    
    # Random sporadic spikes for others
    if np.random.random() < 0.001:
        return np.random.uniform(100, 300)
        
    return 0

def generate_trace(trace_id, service, start_time, parent_span_id=None):
    spans = []
    span_id = str(uuid.uuid4())[:8]
    
    # 1. Calculate Self Processing Time
    self_latency = get_base_latency(service, start_time)
    root_cause_delay = inject_root_cause(service, start_time)
    total_self_duration = self_latency + root_cause_delay
    
    # 2. Call Dependencies (Sequential for simplicity, or parallel)
    # We'll assume sequential calls for 'order', parallel for 'gateway' to make it interesting?
    # Let's stick to simple sequential addition for critical path simulation
    
    children_spans = []
    current_time = start_time + timedelta(milliseconds=np.random.randint(1, 10)) # slight processing before call
    
    max_child_end_time = current_time
    
    for child_svc in DEPENDENCIES.get(service, []):
        # Network delay
        net_delay = np.random.normal(10, 2)
        child_start = current_time + timedelta(milliseconds=net_delay)
        
        child_trace_spans = generate_trace(trace_id, child_svc, child_start, span_id)
        children_spans.extend(child_trace_spans)
        
        # The last span in the list is the child's main span (or we can find it)
        # Actually generate_trace returns a list of spans. 
        # We need to know when the child finished to continue.
        # Let's look at the child's root span (which is the first one we appended?)
        # No, let's just grab the max end_time from children
        
        child_root_span = [s for s in child_trace_spans if s['span_id'] == child_trace_spans[0]['span_id']][0] # It's the one we just created
        # Wait, recursion returns list. The "child root" is the one created in that call.
        
        child_end = child_root_span['end_time']
        if child_end > max_child_end_time:
            max_child_end_time = child_end
            
        # If sequential, next child starts after this one
        current_time = child_end + timedelta(milliseconds=5)

    # 3. Finalize Span
    # End time is max(children end times, self processing end)
    # If we waited for children, our duration = self_processing + children_duration (if sequential)
    # Simplified: End Time = Last Child End + Post Processing
    
    if not DEPENDENCIES.get(service):
        # Leaf node
        end_time = start_time + timedelta(milliseconds=total_self_duration)
    else:
        # Parent node
        # Duration = Self (pre/post) + Children
        # We already advanced 'current_time' past all children
        end_time = current_time + timedelta(milliseconds=total_self_duration * 0.5) # Post-processing
        
    duration_ms = (end_time - start_time).total_seconds() * 1000
    
    # Determine error status
    status = "ok"
    if duration_ms > 2000 or root_cause_delay > 500:
        status = "error"
    if np.random.random() < 0.001:
        status = "error"

    # Create Span Object
    span = {
        "trace_id": trace_id,
        "span_id": span_id,
        "parent_span_id": parent_span_id,
        "service": service,
        "start_time": start_time,
        "end_time": end_time,
        "duration_ms": duration_ms,
        "status": status,
        "root_cause_delay": root_cause_delay # Ground truth for training
    }
    
    # Add this span + children
    return [span] + children_spans

def generate_dataset(minutes=60):
    print(f"Generating {minutes} minutes of trace data...")
    start_dt = datetime.now(timezone.utc) - timedelta(minutes=minutes)
    all_spans = []
    
    # Generate traffic
    # 1 request every 2 seconds approx
    current_dt = start_dt
    end_dt = datetime.now(timezone.utc)
    
    count = 0
    while current_dt < end_dt:
        trace_id = str(uuid.uuid4())
        # Traffic enters at Gateway
        spans = generate_trace(trace_id, "gateway", current_dt)
        all_spans.extend(spans)
        
        # Next request
        step = np.random.exponential(1.0) # avg 1 sec
        current_dt += timedelta(seconds=step)
        count += 1
        if count % 1000 == 0:
            print(f"Generated {count} traces...")
            
    df = pd.DataFrame(all_spans)
    return df

if __name__ == '__main__':
    df = generate_dataset(minutes=60) # 1 hour of data
    
    # Save
    output_path = os.path.join(os.path.dirname(__file__), 'synthetic_telemetry.parquet')
    df.to_parquet(output_path, index=False)
    print(f"Saved {len(df)} spans to {output_path}")
    print(df.head())
