# Spark Airflow ETL Pipeline

## Overview

The project implements a modular, production-grade **ETL (Extract, Transform, Load) pipeline** using **Apache Airflow** for orchestration and **Apache Spark** for distributed data processing. The entire pipeline follows the **Medallion Architecture** ingesting raw data into a "Bronze" layer, cleaning and enriching it into a "Silver" layer, and then aggregating/storing business-ready data in a "Gold" layer.

The stack is fully containerized using **Docker Compose** for seamless local setup and reproducibility.

## Key Features

- **Modern Medallion ETL**: Bronze-Silver-Gold pattern for clean data separation.
- **Airflow + Spark Orchestration**: Automated, scalable job management.
- **News ETL Pipeline**: Fetches, processes, and stores real news articles.
- **Object Storage Integration**: MinIO (S3-compatible) as a data lake.
- **MySQL Integration**: Analytics-ready gold layer with history tracking.
- **Cloud Native Deployability**: Portable to AWS/GCP/Azure.
- **Config as Code**: All configs are versioned.
- **Extensible Modular Jobs**: Each ETL stage is a separate Python Spark script.

## Architecture

```
[News API]
    │
 (Extract → jobs/extract.py)
    │
    ▼
[Bronze Layer  --  MinIO S3 'bronze' bucket]
    │
 (Transform → jobs/transform.py)
    │
    ▼
[Silver Layer -- MinIO S3 'silver' bucket]
    │
 (Load → jobs/load.py)
    │
    ▼
[Gold Layer -- MySQL DB Table (versioned)]
```

- **Orchestration:** Airflow triggers Spark jobs, manages dependencies, retries, and logging.
- **Data Lake:** MinIO stores bronze (raw) and silver (clean) data.
- **Relational Output:** Gold data stored in MySQL with record versioning.

## Pipeline Techniques

- **Idempotent Loading:** Deduplication using URL hashes.
- **Data Validation:** Ensures required fields are present.
- **Audit Columns:** Audit trail at every stage.
- **History Tracking:** Archives old gold records for auditability.

## Technologies Used

- **Apache Airflow 2.9.2**
- **Apache Spark 3.5**
- **Python 3.8**
- **MinIO (S3 interface)**
- **MySQL 8**
- **Docker Compose**
- **Boto3, PyMySQL, pandas**

---

## Sample Configuration and Files

### `airflow_config.json`

```json
{
  "dag": {
    "dag_id": "id",
    "description": "DESCRIPTION",
    "schedule": "@hourly/@weekly",
    "start_date": "2026-01-07T00:00:00Z",
    "catchup": false/true,
    "tags": ["spark", "airflow"]
  },
  "default_args": {
    "owner": "NewsETLTeam",
    "depends_on_past": false/true,
    "email_on_failure": false/true,
    "email_on_retry": false/true,
    "retries": int,
    "retry_delay_minutes": int
  },
  "spark":  {
    "conn_id": "id",
    "executor_cores": int,
    "executor_memory": "_g",
    "driver_memory": "_g",
    "total_executor_cores": int,
    "verbose": true/false
  },
  "tasks": {
    "extract":  {
      "task_id": "id",
      "application": "/****/****/****/extract.py"
    },
    "transform": {
      "task_id": "id",
      "application": "/****/****/****/transform.py"
    },
    "load": {
      "task_id": "id",
      "application": "/****/****/****/load.py"
    }
  }
}
```

### `docker-compose.yaml` (Excerpt)

```
services:
  spark-master:
    build:
      context: .
      dockerfile: Dockerfile.spark
    ports: ["9090:8080", "7077:7077"]
    volumes: ["./jobs:/opt/spark/jobs"]
    command: /opt/spark/bin/spark-class org.apache.spark.deploy.master.Master

  spark-worker:
    build:
      context: .
      dockerfile: Dockerfile.spark
    depends_on: { spark-master: { condition: service_healthy } }
    volumes: ["./jobs:/opt/spark/jobs"]
    command: /opt/spark/bin/spark-class org.apache.spark.deploy.worker.Worker spark://spark-master:7077

  mysql:
    image: mysql:8.0
    environment:
      MYSQL_ROOT_PASSWORD: ${MYSQL_ROOT_PASSWORD}
      MYSQL_DATABASE: ${AIRFLOW_DB}
      MYSQL_USER: ${AIRFLOW_USER}
      MYSQL_PASSWORD: ${AIRFLOW_PASSWORD}
    volumes: ["mysql_data:/var/lib/mysql"]

  minio:
    image: minio/minio:latest
    ports: ["9000:9000", "9001:9001"]
    volumes: ["minio_data:/data"]

  airflow:
    build:
      context: .
      dockerfile: Dockerfile
    ports: ["8080:8080"]
    volumes:
      - ./dags:/opt/airflow/dags
      - ./logs:/opt/airflow/logs
      - ./jobs:/opt/spark/jobs
      - ./startup.sh:/opt/airflow/startup.sh
      - ./airflow_config.json:/opt/airflow/airflow_config.json
    depends_on:
      mysql: { condition: service_healthy }
      minio: { condition: service_healthy }
      spark-master: { condition: service_healthy }
```

---

## Directory Structure

- **dags/**: Airflow DAGs
- **jobs/**: Spark job scripts:
  - extract.py (Bronze ingest)
  - transform.py (Silver transform)
  - load.py (Gold load)
  - utils.py (helpers)
- **logs/**: Airflow logs
- **data/**: (Optional) External datasets
- **.venv/**: (Optional) Python venv

---

## Airflow DAG Overview

- **DAG ID:** `DAG NAME`
- **Schedule:** Hourly/Daily/Weekly
- **Tasks:**
  - **extract:** NewsAPI → Bronze (MinIO/S3)
  - **transform:** Bronze → Silver (MinIO/S3)
  - **load:** Silver → Gold (MySQL)

---

## Spark Jobs Summary

- **extract.py:**
  - Fetches articles from NewsAPI
  - Writes to Bronze
- **transform.py:**
  - Cleans and deduplicates, validates
  - Writes to Silver
- **load.py:**
  - Adds gold-level metadata, versions
  - Writes/updates MySQL gold table

---

## Sample `.env`

```
MINIO_ENDPOINT=http://minio:<port>
MINIO_ACCESS_KEY=<ACCESS_KEY>
MINIO_SECRET_KEY=<SECRET_KEY>
NEWS_API_KEY=<your_api_key>
BRONZE_BUCKET=<bronze>
BRONZE_PATH=<path>
SILVER_BUCKET=<silver>
SILVER_PATH=<path>
GOLD_TABLE=<table>
MYSQL_HOST=<HOST>
MYSQL_PORT=3306
MYSQL_DATABASE=<DB_NAME>
MYSQL_USER=<DB_USER>
MYSQL_PASSWORD=<DB_PASSWORD>
AIRFLOW_USER=<AIRFLOW_DB_USER>
AIRFLOW_PASSWORD=<AIRFLOW_DB_PASSWORD>
AIRFLOW_DB=<AIRFLOW_DB_NAME>
MYSQL_ROOT_PASSWORD=<MYSQL_ROOT_PASSWORD>
```

---

## Running the Project

1. **Configure .env** with secrets and endpoints.
2. **Build and Start**:
   ```bash
   docker-compose up --build
   ```
3. **Access UIs:**
   - Airflow: http://localhost:8080
   - Spark UI: http://localhost:9090
   - MinIO Console: http://localhost:9001
   - MySQL: localhost:3307

---

## Extending for Your Use Case
- **Add new sources:** Write new extract jobs.
- **New transformations:** Edit or add transform.py logic.
- **Different outputs:** Point final load to any SQL/NoSQL system.

---

## Pipeline Flow Diagram

```
                ┌────────────┐
                │  News API  │
                └─────┬──────┘
                      │
                Extract (Spark)
                      │
                      ▼
              [ BRONZE (MinIO/S3) ]
                      │
                Transform (Spark)
                      │
                      ▼
             [ SILVER (MinIO/S3)  ]
                      │
                   Load (Spark)
                      │
                      ▼
                [ GOLD (MySQL) ]
```

---