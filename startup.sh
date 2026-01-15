#!/bin/bash
set -e

echo "Waiting for database..."
until airflow db check 2>/dev/null; do sleep 3; done

echo "Running migrations..."
airflow db migrate

echo "Creating admin user..."
airflow users create \
    --username admin --password admin \
    --firstname Admin --lastname User \
    --role Admin --email admin@example.com || true

echo "Creating Spark connection..."
airflow connections delete spark_default 2>/dev/null || true
airflow connections add spark_default \
    --conn-type spark \
    --conn-host spark://spark-master \
    --conn-port 7077 || true

echo "Starting scheduler..."
airflow scheduler &

echo "Starting webserver..."
exec airflow webserver