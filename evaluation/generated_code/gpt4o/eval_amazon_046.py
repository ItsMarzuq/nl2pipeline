from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, window, expr, lit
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

filtered = events.filter(col("product_category").isNotNull())

sentiment_counts = (
    filtered
    .withWatermark("event_ts", "10 minutes")
    .groupBy(window(col("event_ts"), "1 hour"), col("product_category"))
    .agg(
        expr("sum(case when review_body like '%good%' or review_body like '%excellent%' then 1 else 0 end)").alias("positive_count"),
        expr("sum(case when review_body like '%bad%' or review_body like '%poor%' then 1 else 0 end)").alias("negative_count"),
        expr("sum(case when review_body like '%average%' or review_body like '%ok%' then 1 else 0 end)").alias("neutral_count")
    )
    .select(
        lit("amazon-reviews-raw").alias("source_topic"),
        col("window.start").alias("window_start"),
        col("product_category").alias("group_key"),
        lit("positive_count").alias("metric_name"),
        col("positive_count").alias("metric_value"),
        col("window.end").alias("window_end"),
    )
)

query = (
    sentiment_counts.writeStream
    .format("org.apache.spark.sql.cassandra")
    .option("keyspace", "nl2pipeline")
    .option("table", "aggregated_results")
    .option("checkpointLocation", "/tmp/spark-checkpoints/nl2pipeline/aggregated_results_sentiment")
    .outputMode("append")
    .start()
)

query.awaitTermination()
