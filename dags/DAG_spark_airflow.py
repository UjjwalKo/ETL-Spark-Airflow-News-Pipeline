from airflow.decorators import dag, task
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from datetime import timedelta
from pathlib import Path
from dotenv import load_dotenv
import pendulum
import json
import os

load_dotenv('/opt/airflow/.env')

def load_config(filename):
    config_path = Path("/opt/airflow") / filename
    with open(config_path, 'r') as f:
        return json.load(f)

config = load_config("airflow_config.json")

MINIO_ENDPOINT = os.getenv('MINIO_ENDPOINT')
MINIO_ACCESS_KEY = os.getenv('MINIO_ACCESS_KEY')
MINIO_SECRET_KEY = os.getenv('MINIO_SECRET_KEY')

SPARK_config = {
    "spark.jars": "/opt/spark/jars/hadoop-aws-3.3.4.jar,/opt/spark/jars/aws-java-sdk-bundle-1.12.262.jar,/opt/spark/jars/mysql-connector-j-8.0.33.jar",
    "spark.hadoop.fs.s3a.endpoint": MINIO_ENDPOINT,
    "spark.hadoop.fs.s3a.access.key": MINIO_ACCESS_KEY,
    "spark.hadoop.fs.s3a.secret.key": MINIO_SECRET_KEY,
    "spark.hadoop.fs.s3a.path.style.access": "true",
    "spark.hadoop.fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
    "spark.hadoop.fs.s3a.connection.ssl.enabled": "false",
}

default_args = {
    'owner': config['default_args']['owner'],
    'depends_on_past': config['default_args']['depends_on_past'],
    'email_on_failure': config['default_args']['email_on_failure'],
    'email_on_retry': config['default_args']['email_on_retry'],
    'retries': config['default_args']['retries'],
    'retry_delay': timedelta(minutes=config['default_args']['retry_delay_minutes']),
}

def create_spark_task(task_id, application):
    spark_conf = config['spark']
    return SparkSubmitOperator(
        task_id=task_id,
        application=application,
        conn_id=spark_conf['conn_id'],
        executor_cores=spark_conf['executor_cores'],
        executor_memory=spark_conf['executor_memory'],
        driver_memory=spark_conf['driver_memory'],
        total_executor_cores=spark_conf['total_executor_cores'],
        conf=SPARK_config,
        verbose=spark_conf['verbose'],
        name=task_id,
    )

@dag(
    dag_id=config['dag']['dag_id'],
    description=config['dag']['description'],
    schedule=config['dag']['schedule'],
    start_date=pendulum.parse(config['dag']['start_date']),
    catchup=config['dag']['catchup'],
    tags=config['dag']['tags'],
    default_args=default_args)

def news_etl_pipeline():
    extract_to_bronze = create_spark_task(
        task_id=config['tasks']['extract']['task_id'],
        application=config['tasks']['extract']['application'])
    
    transform_to_silver = create_spark_task(
        task_id=config['tasks']['transform']['task_id'],
        application=config['tasks']['transform']['application'])
    
    load_to_gold = create_spark_task(
        task_id=config['tasks']['load']['task_id'],
        application=config['tasks']['load']['application'])

    extract_to_bronze >> transform_to_silver >> load_to_gold

news_etl_dag = news_etl_pipeline()