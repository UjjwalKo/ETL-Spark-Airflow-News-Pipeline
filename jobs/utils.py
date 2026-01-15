import os
import logging
from datetime import datetime, timezone
from pyspark.sql import SparkSession

MINIO_ENDPOINT = os.getenv('MINIO_ENDPOINT')
MINIO_ACCESS_KEY = os.getenv('MINIO_ACCESS_KEY')
MINIO_SECRET_KEY = os.getenv('MINIO_SECRET_KEY')

MYSQL_HOST = os.getenv('MYSQL_HOST')
MYSQL_PORT = os.getenv('MYSQL_PORT')
MYSQL_DATABASE = os.getenv('MYSQL_DATABASE')
MYSQL_USER = os.getenv('MYSQL_USER')
MYSQL_PASSWORD = os.getenv('MYSQL_PASSWORD')

NEWS_API_KEY = os.getenv('NEWS_API_KEY')

BRONZE_BUCKET = os.getenv('BRONZE_BUCKET')
BRONZE_PATH = os.getenv('BRONZE_PATH')
SILVER_BUCKET = os.getenv('SILVER_BUCKET')
SILVER_PATH = os.getenv('SILVER_PATH')
GOLD_TABLE = os.getenv('GOLD_TABLE')

BRONZE_S3_PATH = f"s3a://{BRONZE_BUCKET}/{BRONZE_PATH}"
SILVER_S3_PATH = f"s3a://{SILVER_BUCKET}/{SILVER_PATH}"
MYSQL_JDBC_URL = f"jdbc:mysql://{MYSQL_HOST}:{MYSQL_PORT}/{MYSQL_DATABASE}?useSSL=false&allowPublicKeyRetrieval=true"
MYSQL_JDBC_PROPS = {"user": MYSQL_USER, "password": MYSQL_PASSWORD, "driver": "com.mysql.cj.jdbc.Driver"}

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')

def get_logger(name):
    return logging.getLogger(name)

def create_spark_session(app_name):
    return SparkSession.builder \
        .appName(app_name) \
        .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT) \
        .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY) \
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY) \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
        .getOrCreate()

def get_runtime():
    return datetime.now(timezone.utc)

def write_parquet(df, path, logger):
    logger.info(f"Writing to: {path}")
    df.write.mode("overwrite").parquet(path)
    logger.info(f"Done: {path}")
    return path

def read_parquet(spark, path, logger):
    logger.info(f"Reading from: {path}")
    return spark.read.parquet(path)