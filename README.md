# Real-Time Fraud Pipeline

A complete end-to-end real-time fraud detection solution built using streaming, batch ETL, feature engineering, DBT analytics, and serving with an inference API.

## Overview

This project simulates credit card transaction ingestion and performs fraud scoring in real time. It covers:

- Data ingestion from producers (simulated transactions) into Kafka
- Stream processing + feature creation with PySpark
- Feature persistency in PostgreSQL (or similar JDBC store)
- Batch modeling and orchestration using dbt analytics
- Real-time inference via FastAPI service
- Full containerized deployment via Docker / docker-compose

## Tech Stack

- Python 3.10+ (core business and ML logic)
- Apache Kafka (purchase event ingestion queue)
- PySpark (`pyspark_app/`) for streaming scoring / feature engineering
- dbt (`dbt_project/`) for offline feature + model pipeline
- PostgreSQL (database target for feature/storage)
- FastAPI (`inference_api/`) for scoring endpoint
- scikit-learn for model training + inference
- `joblib` model and scaler serialization
- Docker and docker-compose for reproducible environment
- airflow (`airflow/`) orchestration of periodic workflows

## Repository Structure

- `producer/` - Kafka producer for synthetic/real transaction events
- `pyspark_app` - Streaming ingest/score processing apps
- `dbt_project` - analytics and feature engineering SQL + metadata
- `inference_api` - model scoring API and serialized model artifacts
- `airflow` - DAG + containerized orchestration script
- `creditcard.csv` - sample dataset used for initial model/data generation

## Methodology

1. Data source: credit card transaction dataset (fraud labels)
2. Producer publishes each record to Kafka topic
3. Spark streaming app consumes events and applies preprocessing + feature rules
4. Engineered features are stored in persistence (PostgreSQL) for historical analytics
5. dbt jobs build cleaned tables and time-window user features
6. Train model from dbt curations (not included in code but implied by `model.joblib`)
7. Real-time inference API loads saved `scaler.joblib` + `model.joblib` and exposes predict endpoint
8. Observability: logs in `logs/`, `airflow/logs`, dbt artifacts

## Setup & Quick Start

### Prerequisites

- Docker Desktop + docker-compose
- Python 3.10+
- Git

### 1) Clone repository

```bash
git clone <your repo> "Real-Time-Fraud-Pipeline"
cd "Real-Time-Fraud-Pipeline"
```

### 2) Start environment

```bash
docker-compose up --build
```

This launches Kafka, Zookeeper, Postgres, services and potentially airflow depending on compose file.

### 3) Run producer

```bash
cd producer
python producer.py
```

### 4) Run stream scoring

```bash
cd pyspark_app
python scoring_app.py
```

### 5) Run inference API

```bash
cd inference_api
python main.py
```

### 6) dbt run (local)

```bash
cd dbt_project/streamguard_dbt
dbt deps
dbt seed
dbt run
dbt test
```

## Endpoints

- `POST /score` (FastAPI inference endpoint)
- `GET /health` (optional health check)

Refer to `inference_api/main.py` for body schema and required fields.

## How to Extend

- Replace placeholder model with training code in `inference_api`.
- Add model retraining DAG to `airflow/dags/streamguard_dbt_dag.py`.
- Add alerting for fraud threshold triggers and downstream Kafka topic.

## Notes

- `model.joblib` and `scaler.joblib` are existing artifacts. To rebuild, add a training script and save into these paths.
- `creditcard.csv` can be used as source.

## References

- dbt docs: https://docs.getdbt.com
- Spark structured streaming: https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html
- FastAPI docs: https://fastapi.tiangolo.com

## Maintenance

- Track dependency versions in each subfolder `requirements.txt`
- Keep Docker images in sync with base images
- Add tests for scoring logic and dbt models (`tests/`) to support CICD
