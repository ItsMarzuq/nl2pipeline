from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    abs,
    array_contains,
    coalesce,
    col,
    concat,
    concat_ws,
    current_timestamp,
    date_format,
    dayofweek,
    from_json,
    isnan,
    length,
    lit,
    lower,
    month,
    regexp_replace,
    round,
    size,
    split,
    substring,
    to_date,
    trim,
    upper,
    when,
    year,
)
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

spark = (
    SparkSession.builder
    .appName("nl2pipeline_job")
    .config("spark.cassandra.connection.host", "cassandra")
    .getOrCreate()
)

schema = StructType([
    StructField("review_id", StringType(), False),
    StructField("customer_id", StringType(), True),
    StructField("product_id", StringType(), False),
    StructField("product_parent", StringType(), True),
    StructField("product_title", StringType(), True),
    StructField("product_category", StringType(), True),
    StructField("star_rating", IntegerType(), True),
    StructField("helpful_votes", IntegerType(), True),
    StructField("total_votes", IntegerType(), True),
    StructField("vine", StringType(), True),
    StructField("verified_purchase", StringType(), True),
    StructField("review_headline", StringType(), True),
    StructField("review_body", StringType(), True),
    StructField("marketplace", StringType(), True),
    StructField("review_date", StringType(), True),
    StructField("ts", StringType(), False),
])

raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "amazon-reviews-raw")
    .option("startingOffsets", "earliest")
    .load()
)

parsed = raw.select(
    col("value").cast("string").alias("payload"),
    from_json(col("value").cast("string"), schema).alias("data"),
)

flat = parsed.select("payload", "data.*")

# review_date is nullable but feeds event_date, a Cassandra partition-key
# column in processed_events — a null there is rejected at write time
# (verified against the live stack).
filtered = flat.filter(
    col("review_date").isNotNull() &
    ((col('star_rating') >= 3) & (col('star_rating') <= 5)) &
    ((col('helpful_votes') >= 0) & (col('helpful_votes') <= 1000)) &
    ((col('total_votes') >= 0) & (col('total_votes') <= 10000)) &
    (col('review_id').isNotNull())
)

query = (
    filtered.select(
        lit("amazon-reviews-raw").alias("source_topic"),
        to_date(col("review_date"), "M d, yyyy").alias("event_date"),
        col("review_id").alias("event_id"),
        col("payload"),
        current_timestamp().alias("ingested_at"),
    )
    .writeStream
    .format("org.apache.spark.sql.cassandra")
    .option("keyspace", "nl2pipeline")
    .option("table", "processed_events")
    .option("checkpointLocation", "/tmp/spark-checkpoints/nl2pipeline/job_176c08354b")
    .outputMode("append")
    .start()
)

query.awaitTermination()
