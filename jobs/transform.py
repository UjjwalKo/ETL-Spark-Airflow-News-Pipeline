from pyspark.sql.functions import *
from utils import (create_spark_session, get_logger, read_parquet, write_parquet,
                    get_runtime, BRONZE_S3_PATH, SILVER_S3_PATH)

logger = get_logger("SILVER_TRANSFORM")

def apply_transformations(bronze_df):
    """
    Transformations:
    1. article_id = MD5(url) - Unique ID for idempotency
    2. title_cleaned - Normalized title
    3. published_at → TIMESTAMP
    4. published_date → DATE
    5. content_length - Character count
    6.  Null handling with defaults
    7. transformation_timestamp - Audit
    """
    logger.info("Applying transformations...")
    silver_df = bronze_df \
        .withColumn(
            "article_id",
            md5(col("url"))
        ) \
        .withColumn(
            "title_cleaned",
            trim(regexp_replace(col("title"), r"\s+", " "))
        ) \
        .withColumn(
            "published_at",
            to_timestamp(col("published_at"), "yyyy-MM-dd'T'HH: mm:ss'Z'")
        ) \
        .withColumn(
            "published_date",
            to_date(col("published_at"))) \
        .withColumn(
            "content_length",
            when(col("content").isNotNull(), length(col("content"))).otherwise(0)) \
        .withColumn(
            "author",
            coalesce(trim(col("author")), lit("Unknown"))) \
        .withColumn(
            "source_id",
            coalesce(col("source_id"), lit("unknown"))) \
        .withColumn(
            "source_name",
            coalesce(col("source_name"), lit("Unknown Source"))) \
        .withColumn(
            "transformation_timestamp",
            current_timestamp()) \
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
            "ingestion_timestamp",
            "transformation_timestamp")
    # Deduplicate by article_id (idempotency)
    silver_df = silver_df.dropDuplicates(["article_id"])
    count = silver_df.count()
    logger.info(f"Transformed {count} records")
    return silver_df

def validate_data(df):
    """
    Rules:
    - title not null/empty
    - url not null/empty
    - article_id exists
    """
    logger.info("Validating data...")
    initial_count = df.count()
    valid_df = df.filter((col("title").isNotNull()) & (length(trim(col("title"))) > 0) & (col("url").isNotNull()) & 
                         (length(trim(col("url"))) > 0) & (col("article_id").isNotNull()))
    
    valid_count = valid_df.count()
    invalid_count = initial_count - valid_count
    if invalid_count > 0:
        logger.warning(f"Filtered {invalid_count} invalid records")
    logger.info(f"{valid_count} valid records")
    return valid_df

def run_transform():
    """
    Main transform function. 
    
    Pipeline:
    1. Create Spark session
    2. Read Bronze data
    3. Apply transformations
    4. Validate data
    5. Write to Silver (overwrite)
    """
    logger.info("STARTING SILVER TRANSFORMATION")
    logger.info(f"Runtime: {get_runtime().isoformat()}")
    spark = None
    try:
        spark = create_spark_session("NewsETL_Silver")
        bronze_df = read_parquet(spark, BRONZE_S3_PATH, logger)
        silver_df = apply_transformations(bronze_df)
        validated_df = validate_data(silver_df)
        logger.info("Sample data:")
        validated_df.show(5, truncate=50)
        output_path = write_parquet(validated_df, SILVER_S3_PATH, logger)
        logger.info("SILVER TRANSFORMATION COMPLETED!")
        logger.info(f"Output: {output_path}")
        
    except Exception as e: 
        logger.error(f"Failed: {e}")
        raise
    finally:
        if spark: 
            spark.stop()
            logger.info("Spark stopped")

run_transform()