from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, window, count, lit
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

positive_keywords = ["good", "excellent", "amazing", "fantastic", "great"]
negative_keywords = ["bad", "poor", "terrible", "awful", "worst"]

positive_reviews = filtered.filter(
    col("review_body").rlike("|".join(positive_keywords))
)

negative_reviews = filtered.filter(
    col("review_body").rlike("|".join(negative_keywords))
)

positive_agg = (
    positive_reviews
    .withWatermark("event_ts", "10 minutes")
    .groupBy(window(col("event_ts"), "1 hour"), col("product_category"))
    .agg(count("review_id").alias("positive_count"))
    .select(
        lit("amazon-reviews-raw").alias("source_topic"),
        col("window.start").alias("window_start"),
        col("product_category").alias("group_key"),
        lit("positive_review_count").alias("metric_name"),
        col("positive_count").cast("float").alias("metric_value"),
        col("window.end").alias("window_end"),
    )
)

negative_agg = (
    negative_reviews
    .withWatermark("event_ts", "10 minutes")
    .groupBy(window(col("event_ts"), "1 hour"), col("product_category"))
    .agg(count("review_id").alias("negative_count"))
    .select(
        lit("amazon-reviews-raw").alias("source_topic"),
        col("window.start").alias("window_start"),
        col("product_category").alias("group_key"),
        lit("negative_review_count").alias("metric_name"),
        col("negative_count").cast("float").alias("metric_value"),
        col("window.end").alias("window_end"),
    )
)

positive_query = (
    positive_agg.writeStream
    .format("org.apache.spark.sql.cassandra")
    .option("keyspace", "nl2pipeline")
    .option("table", "aggregated_results")
    .option("checkpointLocation", "/tmp/spark-checkpoints/nl2pipeline/positive_reviews")
    .outputMode("append")
    .start()
)

negative_query = (
    negative_agg.writeStream
    .format("org.apache.spark.sql.cassandra")
    .option("keyspace", "nl2pipeline")
    .option("table", "aggregated_results")
    .option("checkpointLocation", "/tmp/spark-checkpoints/nl2pipeline/negative_reviews")
    .outputMode("append")
    .start()
)

positive_query.awaitTermination()
negative_query.awaitTermination()
