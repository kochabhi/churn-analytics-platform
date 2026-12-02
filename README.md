# Customer Churn Analytics Platform

An end-to-end streaming data platform that turns live telecom customer events into churn predictions and a
business-ready reporting table. Everything runs locally with Docker Compose, orchestrated by Airflow.

```
 event producer ──► Kafka ──► stream processor ──► Postgres (raw)
  (synthetic,       topic:      (consumer)              │
   1 event/min)   customer_events                       ▼
                                          PySpark transformation  ──► Postgres (transformed)
                                                                              │
                                          churn model (scikit-learn,          ▼
                                          scored with PySpark)    ──► Postgres (predictions)
                                                                              │
                                          business layer (pandas) ──► Postgres (gold) ──► Superset
```

## What each stage does

| Stage | Code | Airflow DAG / schedule |
|---|---|---|
| **Produce events.** Generates realistic synthetic customer events by sampling each column's real value distribution from a public telecom customer-churn dataset (7,043 California customers), and publishes them to the `customer_events` Kafka topic. | `data_producer/incremental_event_producer.py` | `incremental_event_producer_dag` (manual) |
| **Ingest.** Kafka consumer that creates the `customer_events` schema if needed and writes each event to `telecom_customer_events_raw`. | `streaming_pipeline/stream_processor.py` | `stream_processor_dag` (manual) |
| **Transform.** PySpark job that loads only events newer than the last processed timestamp, cleans types, maps binary fields, one-hot encodes categorical fields, log-transforms and standardizes revenue columns, and writes the feature table. | `notebooks/data_transformation.py` | `data_transformation_dag` (every 5 min) |
| **Predict.** Loads new rows incrementally, scores them with a random-forest model (tuned with grid search on ROC-AUC), and writes the churn prediction and probability per customer. | `ml_model/churn_prediction.py`, `ml_model/ml_random_forest.ipynb` | `churn_prediction_dag` (every 15 min) |
| **Business layer.** Reverses the encoding and scaling so analysts see readable values (plans, contract types, dollar amounts) next to the prediction, in a gold table for dashboards. | `notebooks/business_layer.py` | `business_layer_dag` (every 20 min) |

## Stack

Apache Kafka · Apache Spark (PySpark) · Apache Airflow 2.9 · PostgreSQL 15 · Apache Superset · scikit-learn ·
pandas · Docker Compose

## Run it

```bash
cd churn-analytics-platform
docker build -f Dockerfile.airflow -t custom-airflow:latest .
docker compose up -d
```

- Airflow: http://localhost:8080 (turn on the DAGs, then trigger the producer and stream processor)
- Superset: http://localhost:8088 (connect it to Postgres and chart the gold table)

The model file `ml_model/churn_model.pkl` is stored with Git LFS: run `git lfs install && git lfs pull` after
cloning. Credentials in `docker-compose.yml` are local demo defaults only.

## Layout

```
churn-analytics-platform/
  dags/                 Airflow DAGs, one per stage
  data_producer/        synthetic Kafka event producer
  streaming_pipeline/   Kafka -> Postgres consumer
  notebooks/            PySpark transformation and pandas business layer
  ml_model/             model training notebook, trained model, scoring job, source dataset
  docker-compose.yml    Kafka, Spark, Airflow, Postgres, Superset
```
