# Predictive Microservices Bottleneck Detection

This project implements a prototype for predicting microservice bottlenecks using telemetry data and machine learning (XGBoost).

## Project Structure

- `data/`: Contains the synthetic data generator.
- `features/`: Contains feature engineering logic.
- `notebooks/`: Contains the model training script.
- `scripts/`: Contains the real-time alert simulator.
- `spring/`: Contains documentation for Spring Boot instrumentation.

## Prerequisites

- Python 3.8+
- Required libraries: `pandas`, `numpy`, `xgboost`, `scikit-learn`, `joblib`, `pyarrow`

Install dependencies:
```bash
pip install pandas numpy xgboost scikit-learn joblib pyarrow
```

## Usage

### 1. Generate Synthetic Data
Generate 4 hours of synthetic telemetry data for 5 services.
```bash
python data/gen_synthetic_telemetry.py
```
Output: `data/synthetic_telemetry.parquet`

### 2. Train the Model
Train an XGBoost classifier to predict future bottlenecks.
```bash
python notebooks/train_xgb.py
```
Output: `notebooks/xgb_model.joblib` and `notebooks/model_features.joblib`

### 3. Run Alert Simulation
Simulate real-time alerting on the data stream.
```bash
python scripts/alert_simulator.py
```

## Next Steps
- Connect to real Prometheus/Jaeger data sources.
- Deploy the model as a REST API.
- Integrate alerts with Slack/PagerDuty.
