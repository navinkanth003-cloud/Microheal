import streamlit as st
import pandas as pd
import time
import sys
import os
import altair as alt

# Add parent directory to path
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
from scripts.monitor_engine import MonitorEngine

st.set_page_config(page_title="MicroHeal Dashboard", layout="wide")

st.title("MicroHeal: Predictive Microservices Optimization")

# Sidebar: Configuration
st.sidebar.header("Configuration")
source_type = st.sidebar.selectbox("Data Source", ["Mock Simulation", "Prometheus", "Kafka", "Log File"])

config = {}
if source_type == "Prometheus":
    config['url'] = st.sidebar.text_input("Prometheus URL", "http://localhost:9090")
elif source_type == "Kafka":
    config['topic'] = st.sidebar.text_input("Kafka Topic", "telemetry")
elif source_type == "Log File":
    uploaded_file = st.sidebar.file_uploader("Upload Log File", type=['txt', 'csv', 'log', 'parquet'])
    if uploaded_file:
        # Save to temp file
        temp_path = os.path.join(os.path.dirname(__file__), 'temp_upload.parquet')
        with open(temp_path, "wb") as f:
            f.write(uploaded_file.getbuffer())
        config['file_path'] = temp_path
        st.sidebar.success("File uploaded successfully.")

start_btn = st.sidebar.button("Analyse")
stop_btn = st.sidebar.button("Stop")

# Session State for Engine
if 'engine' not in st.session_state:
    st.session_state.engine = None

if start_btn:
    if st.session_state.engine:
        st.session_state.engine.stop()
    
    # Map UI selection to engine source type
    engine_source = 'mock'
    if source_type == 'Prometheus': engine_source = 'prometheus'
    elif source_type == 'Kafka': engine_source = 'kafka'
    elif source_type == 'Log File': engine_source = 'file'
    
    st.session_state.engine = MonitorEngine(source_type=engine_source, config=config)
    st.session_state.engine.start()
    st.success(f"Started analysis using {source_type}")

if stop_btn:
    if st.session_state.engine:
        st.session_state.engine.stop()
        st.session_state.engine = None
        st.warning("Analysis stopped.")

# Main Dashboard
if st.session_state.engine:
    # Single placeholder for the entire dashboard to prevent appending
    dashboard_placeholder = st.empty()
    
    while True:
        # Fetch data from engine
        data = st.session_state.engine.get_data()
        risks = st.session_state.engine.get_risks()
        
        with dashboard_placeholder.container():
            if not data.empty:
                # KPIs
                kpi_col1, kpi_col2, kpi_col3 = st.columns(3)
                latest_p95 = data['p95_latency_ms'].iloc[-1]
                avg_rps = data['rps'].mean()
                
                kpi_col1.metric("Current p95 Latency", f"{latest_p95:.1f} ms")
                kpi_col2.metric("Avg RPS", f"{avg_rps:.1f}")
                kpi_col3.metric("Buffered Events", len(data))
                
                # Charts
                # Fix Y-axis to prevent jumping: use a minimum max of 800ms, but allow expansion
                y_max = max(800, data['p95_latency_ms'].max() * 1.1)
                
                chart = alt.Chart(data.tail(100)).mark_line().encode(
                    x=alt.X('timestamp:T', axis=alt.Axis(format='%H:%M:%S'), title='Time'),
                    y=alt.Y('p95_latency_ms:Q', scale=alt.Scale(domain=[0, y_max]), title='p95 Latency (ms)'),
                    color='service:N',
                    tooltip=['timestamp', 'service', 'endpoint', 'p95_latency_ms']
                ).properties(
                    title="Real-time Latency (p95)",
                    height=300
                )
                st.altair_chart(chart, use_container_width=True)
                
            if risks:
                risk_df = pd.DataFrame(risks)
                # Highlight high risk
                def highlight_risk(val):
                    color = 'red' if val > 0.5 else 'green'
                    return f'color: {color}'

                st.subheader("Current Risk Assessment")
                st.dataframe(risk_df.style.applymap(highlight_risk, subset=['risk_score']))
                
                # Alert Banner
                # Alert Banner
                high_risks = [r for r in risks if r['risk_score'] > 0.5]
                if high_risks:
                    st.markdown("### 🚨 Active Alerts & Root Cause Analysis")
                    for r in high_risks:
                        with st.expander(f"High Risk: {r['service']} (Score: {r['risk_score']:.2f})", expanded=True):
                            st.error(f"Predicted Bottleneck in {r['service']}")
                            
                            if 'rca' in r and r['rca']:
                                st.markdown("**Why? Top Contributing Factors (SHAP):**")
                                rca_df = pd.DataFrame(r['rca'])
                                # Format shap value
                                rca_df['shap_value'] = rca_df['shap_value'].map('{:.4f}'.format)
                                st.table(rca_df)
                            else:
                                st.warning("No RCA data available.")
            else:
                st.info("Waiting for sufficient data to calculate risks...")
            
        time.sleep(1)
else:
    st.info("Select a data source and click 'Analyse' to start monitoring.")
    st.markdown("""
    ### Features
    - **Mock Simulation**: Generates synthetic traffic with anomalies.
    - **Prometheus**: Connects to live Prometheus instance.
    - **Kafka**: Consumes metrics from Kafka topic.
    """)
