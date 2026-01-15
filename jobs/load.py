from pyspark.sql.functions import col, lit, current_timestamp
from pyspark.sql.types import BooleanType, TimestampType

from utils import (create_spark_session, get_logger, read_parquet, get_runtime, SILVER_S3_PATH, 
                   GOLD_TABLE, MYSQL_JDBC_URL, MYSQL_JDBC_PROPS)
logger = get_logger("GOLD_LOAD")

def add_gold_metadata(silver_df, pipeline_runtime):
    """
    Add Gold layer metadata columns.
    
    Adds:
    - is_latest: TRUE (current version)
    - pipeline_runtime: When pipeline executed
    - created_at: Record creation time
    - updated_at: Last update time
    
    FLAGS EXPLANATION:
    
    is_latest = TRUE  → Current/latest version
    is_latest = FALSE → Historical version (updated by newer run)
    
    pipeline_runtime → Timestamp of this pipeline run. Useful for debugging and auditing
    """
    logger.info("Adding Gold metadata...")
    
    gold_df = silver_df \
        .withColumn(
            "is_latest",
            lit(True).cast(BooleanType())
        ) \
        .withColumn(
            "pipeline_runtime",
            lit(pipeline_runtime).cast(TimestampType())
        ) \
        .withColumn(
            "created_at",
            current_timestamp()
        ) \
        .withColumn(
            "updated_at",
            current_timestamp()
        ) \
        .select(
            "article_id",
            "source_id",
            "source_name",
            "author",
            "title",
            "title_cleaned",
            "description",
            "url",
            "url_to_image",
            "published_at",
            "published_date",
            "content",
            "content_length",
            "is_latest",
            "pipeline_runtime",
            "created_at",
            "updated_at")
    
    count = gold_df.count()
    logger.info(f"Total {count} records with metadata")
    return gold_df

def mark_old_records_in_mysql(spark, new_article_ids:  list):
    """
    Marking existing records as OLD (is_latest = FALSE).
    Logic:
    - If article already exists AND being updated
    - Mark old version as is_latest = FALSE
    - New version will have is_latest = TRUE
    
    This implements versioning/history tracking. 
    """
    if not new_article_ids:
        logger.info("No existing records to update")
        return
    logger.info(f"Marking {len(new_article_ids)} existing records as OLD...")
    try:
        # Reading existing records
        existing_df = spark.read.jdbc(MYSQL_JDBC_URL, GOLD_TABLE, properties=MYSQL_JDBC_PROPS)
        
        # Finding records to mark as old
        records_to_update = existing_df.filter((col("article_id").isin(new_article_ids)) & (col("is_latest") == True))
        update_count = records_to_update.count()
        if update_count > 0:
            # Update is_latest to FALSE
            updated_df = records_to_update \
                .withColumn("is_latest", lit(False).cast(BooleanType())) \
                .withColumn("updated_at", current_timestamp())
            # Writing back to MySQL (append mode - will be handled by upsert)
            updated_df.write.jdbc(MYSQL_JDBC_URL,f"{GOLD_TABLE}_history", mode="append", properties=MYSQL_JDBC_PROPS)
            logger.info(f"Archived {update_count} old records to history")    
    except Exception as e:
        logger.warning(f"Could not update old records: {e}")


def write_to_mysql(df):
    """
    Write Gold data to MySQL.
    
    IDEMPOTENCY: 
    - Uses overwrite mode for simplicity
    - Each run replaces data with same article_id
    """
    logger.info(f"Writing to MySQL table: {GOLD_TABLE}")
    df.write.jdbc(MYSQL_JDBC_URL, GOLD_TABLE, mode="overwrite", properties=MYSQL_JDBC_PROPS)
    logger.info(f"Successfully wrote to MySQL")

def run_load():
    logger.info("STARTING GOLD LOAD")
    pipeline_runtime = get_runtime()
    logger.info(f"Runtime: {pipeline_runtime.isoformat()}")
    spark = None
    try:
        spark = create_spark_session("NewsETL_Gold")
        silver_df = read_parquet(spark, SILVER_S3_PATH, logger)
        gold_df = add_gold_metadata(silver_df, pipeline_runtime)
        logger. info("Sample data:")
        gold_df.show(5, truncate=50)
        gold_df.printSchema()
        
        article_ids = [row.article_id for row in gold_df.select("article_id").collect()]
        
        # Markig old records for history tracking
        mark_old_records_in_mysql(spark, article_ids)
        
        write_to_mysql(gold_df)
        logger.info("GOLD LOAD COMPLETED!")
        logger.info(f"Table: {GOLD_TABLE}")
        
    except Exception as e: 
        logger.error(f"Failed: {e}")
        raise
        
    finally: 
        if spark: 
            spark.stop()
            logger.info("Spark stopped")

run_load()