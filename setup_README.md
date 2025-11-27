# Predictive Microservices Bottleneck System - Setup Guide

This guide will help you set up the environment, install dependencies, and run the various components of the system.

## Prerequisites

*   **Python 3.10 - 3.12** (Note: Python 3.14 is currently not supported by some dependencies)
*   **pip** (Python package manager)

## 1. Environment Setup

It is recommended to use a virtual environment to manage dependencies.

### Windows (PowerShell)
```powershell
# Create virtual environment
py -3.12 -m venv venv

# Activate environment
.\venv\Scripts\activate
```

### Linux/macOS
```bash
# Create virtual environment
python3 -m venv venv

# Activate environment
source venv/bin/activate
```

## 2. Install Dependencies

Install all required libraries using `requirements.txt`:

```bash
pip install -r requirements.txt
```

## 3. Running the System

The system consists of several components. You can run them in the following order:

### Step 1: Generate Synthetic Data
Create historical telemetry data for training the model.

```bash
python data/gen_synthetic_telemetry.py
```
*Output:* `data/synthetic_telemetry.parquet`

### Step 2: Train the Model
Train the XGBoost model using the generated data.

```bash
python notebooks/train_xgb.py
```
*Output:* `notebooks/xgb_model.joblib`, `notebooks/model_features.joblib`

### Step 3: Run the Dashboard
Launch the interactive Streamlit dashboard to monitor the system.

```bash
streamlit run dashboard/app.py
```
*   **Mock Simulation**: Default mode. Simulates traffic and anomalies.
*   **Prometheus**: Connect to a live Prometheus server (e.g., `http://localhost:9090`).
*   **Kafka**: Connect to a Kafka topic (e.g., `telemetry`).
*   **Log File**: Upload a `.parquet` or `.csv` file to replay historical data.

### Step 4: Run Standalone Monitors (Optional)
If you don't want the UI, you can run the headless monitors in the terminal.

**Real-time Monitor (Prometheus/Mock):**
```bash
python scripts/realtime_monitor.py
```

**Kafka Monitor:**
```bash
python scripts/kafka_monitor.py
```

## Troubleshooting

*   **`ModuleNotFoundError`**: Ensure your virtual environment is activated and you have run `pip install -r requirements.txt`.
*   **`pyarrow` build error**: This usually happens on Python 3.13/3.14. Please downgrade to Python 3.12 or 3.11.
*   **Streamlit not found**: Ensure the `Scripts` folder of your virtual environment is in your PATH, or run using `python -m streamlit run ...`.
