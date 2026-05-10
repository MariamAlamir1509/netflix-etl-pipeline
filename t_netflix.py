import os
from pyspark.sql import SparkSession
import pyspark.sql.functions as F
from pyspark.sql.types import DoubleType

os.environ["HADOOP_USER_NAME"] = "root"

spark = SparkSession.builder \
    .appName('NetflixStarSchemaTransformations') \
    .master('yarn') \
    .config("spark.hadoop.fs.defaultFS", "hdfs://hadoop-namenode:9000") \
    .config("spark.hadoop.yarn.resourcemanager.hostname", "resourcemanager") \
    .config("spark.hadoop.yarn.resourcemanager.address", "resourcemanager:8032") \
    .config("spark.hadoop.yarn.resourcemanager.scheduler.address", "resourcemanager:8030") \
    .config("spark.driver.host", "172.30.1.13") \
    .config("spark.driver.bindAddress", "0.0.0.0") \
    .config("spark.executor.memory", "512m") \
    .config("spark.yarn.am.memory", "512m") \
    .getOrCreate()

# ── CHANGE 1: Updated HDFS paths for Netflix data ─────────────────────────────
HDFS_BRONZE_PATH = "hdfs://hadoop-namenode:9000/user/root/datalake/bronze/titles_data/"
GOLD_BASE_PATH   = "hdfs://hadoop-namenode:9000/user/root/datalake/gold/netflix/"

# ── The generate_static_date_dim function is UNCHANGED ────────────────────────
# It's generic enough to work for any domain
def generate_static_date_dim(spark, start_date="2024-01-01", end_date="2030-12-31"):
    df = spark.sql(f"SELECT CAST('{start_date}' AS DATE) as start, CAST('{end_date}' AS DATE) as end")
    df = df.select(
        F.explode(
            F.sequence(F.to_date("start"), F.to_date("end"), F.expr("interval 1 day"))
        ).alias("date")
    )
    dim_date = df.select(
        F.date_format("date", "yyyyMMdd").cast("int").alias("date_key"),
        "date",
        F.year("date").alias("year"),
        F.month("date").alias("month"),
        F.dayofmonth("date").alias("day"),
        F.date_format("date", "EEEE").alias("day_name"),
        F.dayofweek("date").alias("day_of_week"),
        F.weekofyear("date").alias("week_of_year"),
        F.quarter("date").alias("quarter"),
        F.when(F.dayofweek("date").isin(1, 7), True).otherwise(False).alias("is_weekend")
    )
    return dim_date


try:
    df_bronze = spark.read.parquet(HDFS_BRONZE_PATH)
    df_bronze = df_bronze.withColumn("event_time", F.to_timestamp("event_time"))

    # ── dim_time: unchanged logic, same generic calendar dimension ─────────────
    try:
        spark.read.parquet(f"{GOLD_BASE_PATH}dim_time")
        print("dim_time already exists. Skipping generation.")
    except Exception:
        print("dim_time not found. Generating static dimension...")
        static_date_table = generate_static_date_dim(spark)
        static_date_table.coalesce(1).write.mode("overwrite").parquet(f"{GOLD_BASE_PATH}dim_time")

    # ── CHANGE 2: dim_source replaces dim_sensor ──────────────────────────────
    # In the original, dim_sensor tracked IoT device metadata.
    # Here, dim_source tracks the ingestion feed (NETFLIX-FEED-1 etc.)
    new_dim_source = df_bronze.select("source_id").distinct() \
        .withColumn("feed_type",    F.lit("Netflix-Catalog-Feed")) \
        .withColumn("feed_version", F.lit("1.0.0"))

    try:
        existing_dim_source = spark.read.parquet(f"{GOLD_BASE_PATH}dim_source")
        final_dim_source = existing_dim_source.unionByName(new_dim_source) \
            .dropDuplicates(["source_id"])
        print("Merging new sources into existing dimension...")
    except Exception:
        print("dim_source not found. Starting fresh.")
        final_dim_source = new_dim_source

    final_dim_source.write.mode("overwrite").parquet(f"{GOLD_BASE_PATH}dim_source")

    # ── CHANGE 3: dim_title — new dimension that didn't exist in the original ──
    # Descriptive attributes of each title (the "what") belong in a dimension,
    # not the fact table. This follows star schema best practices.
    dim_title = df_bronze.select(
        "id",
        "title",
        "type",               # MOVIE or SHOW
        "description",
        "release_year",
        "age_certification",
        "runtime",
        "genres",
        "production_countries",
        "seasons",
        "imdb_id"
    ).dropDuplicates(["id"])

    try:
        existing_dim_title = spark.read.parquet(f"{GOLD_BASE_PATH}dim_title")
        final_dim_title = existing_dim_title.unionByName(dim_title) \
            .dropDuplicates(["id"])
        print("Merging new titles into existing dim_title...")
    except Exception:
        print("dim_title not found. Starting fresh.")
        final_dim_title = dim_title

    final_dim_title.write.mode("overwrite").parquet(f"{GOLD_BASE_PATH}dim_title")

    # ── CHANGE 4: fact_title_scores replaces fact_sensor_readings ─────────────
    # The original fact table held sensor measurements (temperature, NDVI, etc.)
    # This fact table holds the scoring/popularity METRICS for each title.
    # Each row = one ingestion event for a title (a title can be re-ingested with updated scores)
    fact_title_scores = df_bronze \
        .withColumn("time_key", F.date_format("event_time", "yyyyMMddHHmmss")) \
        .withColumn("date_key", F.date_format("event_time", "yyyyMMdd").cast("int")) \
        .select(
            "time_key",       # when was this record ingested
            "date_key",       # FK → dim_time
            "id",             # FK → dim_title
            "source_id",      # FK → dim_source
            # ── The actual measurable metrics (facts) ──
            "imdb_score",
            "imdb_votes",
            "tmdb_popularity",
            "tmdb_score"
        )

    print("Writing Netflix Star Schema tables to HDFS Gold Layer...")
    fact_title_scores.write.mode("overwrite").parquet(f"{GOLD_BASE_PATH}fact_title_scores")

    print("Gold Layer (Star Schema) created successfully.")
    print("Tables: dim_time | dim_source | dim_title | fact_title_scores")

except Exception as e:
    print(f"Transformation failed: {e}")
    raise e

finally:
    spark.stop()
