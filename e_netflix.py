import os
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField,
    StringType, DoubleType, IntegerType, FloatType
)

os.environ["HADOOP_USER_NAME"] = "root"

spark = SparkSession.builder \
    .appName('NetflixBatchIngestionJob') \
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

print("SparkConnectedSuccessfully")

# ── CHANGE 1: New schema matching titles.csv + simulator metadata columns ──────
titles_schema = StructType([
    StructField("id",                   StringType(),  True),
    StructField("title",                StringType(),  True),
    StructField("type",                 StringType(),  True),   # MOVIE or SHOW
    StructField("description",          StringType(),  True),
    StructField("release_year",         IntegerType(), True),
    StructField("age_certification",    StringType(),  True),
    StructField("runtime",              IntegerType(), True),
    StructField("genres",               StringType(),  True),   # stored as string e.g. "['drama','crime']"
    StructField("production_countries", StringType(),  True),
    StructField("seasons",              FloatType(),   True),   # nullable (movies have no seasons)
    StructField("imdb_id",              StringType(),  True),
    StructField("imdb_score",           DoubleType(),  True),
    StructField("imdb_votes",           DoubleType(),  True),
    StructField("tmdb_popularity",      DoubleType(),  True),
    StructField("tmdb_score",           DoubleType(),  True),
    # ── CHANGE 2: Simulator metadata fields (replacing sensor_id / event_time) ──
    StructField("source_id",            StringType(),  True),   # e.g. NETFLIX-FEED-3
    StructField("event_time",           StringType(),  True),
])

# ── CHANGE 3: Updated landing zone path ───────────────────────────────────────
input_path = "file:///home/jovyan/work/data/raw_title_pings/"

print(f"Reading batch data from: {input_path}")

try:
    raw_df = spark.read \
        .schema(titles_schema) \
        .json(input_path)

    record_count = raw_df.count()

    if record_count > 0:
        # ── CHANGE 4: Updated HDFS destination path for Netflix data ──────────
        hdfs_output_path = "hdfs://hadoop-namenode:9000/user/root/datalake/bronze/titles_data/"

        print(f" Processing {record_count} records...")
        print(f" Writing to HDFS (Bronze Layer): {hdfs_output_path}")

        # ── CHANGE 5: coalesce(4) added to avoid the Small File Problem ───────
        # Without this, 1 JSON file in = 1 tiny Parquet file out
        raw_df.coalesce(4).write \
            .mode("append") \
            .format("parquet") \
            .save(hdfs_output_path)

        print("Batch ingestion complete. Data saved as Parquet.")
    else:
        print("No new data found in the landing zone.")

except Exception as e:
    print(f"Error during Spark processing: {e}")

finally:
    spark.stop()
    print("Spark Session Stopped.")
