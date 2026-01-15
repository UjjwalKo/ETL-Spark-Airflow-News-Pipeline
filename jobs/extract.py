import sys
sys.path.insert(0, '/opt/spark/jobs')
sys.path.insert(0, '/opt/airflow/jobs')
import json
import requests
from pyspark.sql.functions import col, current_timestamp

from utils import (create_spark_session, get_logger, write_parquet, 
                   get_runtime, NEWS_API_KEY, BRONZE_S3_PATH)

logger = get_logger("BRONZE_EXTRACT")

def fetch_news_from_api():
    logger.info("Fetching from NewsAPI...")
    url = f"https://newsapi.org/v2/everything?q=bitcoin&apiKey={NEWS_API_KEY}"
    response = requests.get(url)
    response.raise_for_status()
    data = response.json()
    if data.get('status') != 'ok':
        raise Exception(f"API Error: {data.get('message')}")
    logger.info(f"Fetched {len(data.get('articles', []))} articles")
    return data.get('articles', [])

def run_extract():
    logger.info("BRONZE EXTRACTION START")
    logger.info(f"Runtime: {get_runtime()}")
    articles = fetch_news_from_api()
    if not articles:
        logger.warning("No articles!")
        return
    spark = None
    try:
        spark = create_spark_session("NewsETL_Bronze")
        # Converting list of dicts to JSON strings, then read as JSON
        json_strings = [json.dumps(a) for a in articles]
        rdd = spark.sparkContext.parallelize(json_strings)
        df = spark.read.json(rdd)
        
        bronze_df = df.select(
            col("source.id").alias("source_id"),
            col("source.name").alias("source_name"),
            col("author"),
            col("title"),
            col("description"),
            col("url"),
            col("urlToImage").alias("url_to_image"),
            col("publishedAt").alias("published_at"),
            col("content")
        ).withColumn("ingestion_timestamp", current_timestamp())
        
        logger.info(f"Processed {bronze_df.count()} records")
        
        write_parquet(bronze_df, BRONZE_S3_PATH, logger)
        
        logger.info("BRONZE EXTRACTION DONE")
        
    except Exception as e:
        logger.error(f"Failed:  {e}")
        raise
        
    finally: 
        if spark: 
            spark.stop()
            logger.info("Spark stopped")

run_extract()