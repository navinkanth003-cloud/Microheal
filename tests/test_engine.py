import sys
import os
import time
import pandas as pd

# Add parent directory to path
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
from scripts.monitor_engine import MonitorEngine

def test_engine():
    print("Initializing MonitorEngine...")
    # Use Mock source
    engine = MonitorEngine(source_type='mock')
    
    if engine.model is None:
        print("Failed to load model!")
        return
        
    print("Starting engine...")
    engine.start()
    
    print("Waiting for data collection (10s)...")
    time.sleep(10)
    
    print("Fetching risks...")
    risks = engine.get_risks()
    print(f"Found {len(risks)} risks.")
    
    if risks:
        print("First risk sample:")
        print(risks[0])
        if 'rca' in risks[0]:
            print("RCA Data found:", risks[0]['rca'])
    else:
        print("No risks found yet (might need more time or data).")
        
    print("Stopping engine...")
    engine.stop()
    print("Test Complete.")

if __name__ == "__main__":
    test_engine()
