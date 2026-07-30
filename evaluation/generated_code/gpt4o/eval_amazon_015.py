from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, min, max, avg, count, lit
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

agg = (
    filtered
    .withWatermark("event_ts", "10 minutes")
    .groupBy(col("product_category"))
    .agg(
        min("star_rating").alias("min_star_rating"),
        max("star_rating").alias("max_star_rating"),
        avg("star_rating").alias("avg_star_rating"),
        count("review_id").alias("total_review_count")
    )
    .select(
        lit("amazon-reviews-raw").alias("source_topic"),
        col("product_category").alias("group_key"),
        lit("min_star_rating").alias("metric_name"),
        col("min_star_rating").alias("metric_value"),
        lit(None).cast(TimestampType()).alias("window_start"),
        lit(None).cast(TimestampType()).alias("window_end"),
    )
)

query = (
    agg.writeStream
    .format("org.apache.spark.sql.cassandra")
    .option("keyspace", "nl2pipeline")
    .option("table", "aggregated_results")
    .option("checkpointLocation", "/tmp/spark-checkpoints/nl2pipeline/aggregated_results")
    .outputMode("append")
    .start()
)

query.awaitTermination()
