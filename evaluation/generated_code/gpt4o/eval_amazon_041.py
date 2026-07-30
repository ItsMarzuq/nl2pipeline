from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, window, avg, count, sum
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType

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

events = (
    raw.select(from_json(col("value").cast("string"), schema).alias("data"))
    .select("data.*")
    .withColumn("event_ts", col("ts").cast(TimestampType()))
)

filtered = events.filter(
    (col("verified_purchase") == "Y") &
    (col("star_rating") >= 4) &
    col("product_category").isNotNull()
)

agg = (
    filtered
    .withWatermark("event_ts", "10 minutes")
    .groupBy(window(col("event_ts"), "1 hour"), col("product_category"))
    .agg(
        count("review_id").alias("review_count"),
        avg("star_rating").alias("avg_star_rating"),
        sum("helpful_votes").alias("total_helpful_votes")
    )
    .select(
        col("window.start").alias("window_start"),
        col("product_category").alias("group_key"),
        col("review_count"),
        col("avg_star_rating"),
        col("total_helpful_votes"),
        col("window.end").alias("window_end"),
    )
)

query = (
    agg.writeStream
    .format("parquet")
    .option("path", "/path/to/output/parquet")
    .option("checkpointLocation", "/tmp/spark-checkpoints/nl2pipeline/aggregated_results_parquet")
    .outputMode("append")
    .start()
)

query.awaitTermination()
