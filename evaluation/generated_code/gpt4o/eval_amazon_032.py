from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, trim, current_timestamp, to_date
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

parsed = raw.select(
    col("value").cast("string").alias("payload"),
    from_json(col("value").cast("string"), schema).alias("data"),
)

cleaned = (
    parsed.select(
        col("payload"),
        col("data.review_id").alias("review_id"),
        col("data.customer_id").alias("customer_id"),
        col("data.product_id").alias("product_id"),
        col("data.product_parent").alias("product_parent"),
        trim(col("data.product_title")).alias("product_title"),
        trim(col("data.product_category")).alias("product_category"),
        col("data.star_rating").alias("star_rating"),
        col("data.helpful_votes").alias("helpful_votes"),
        col("data.total_votes").alias("total_votes"),
        trim(col("data.vine")).alias("vine"),
        trim(col("data.verified_purchase")).alias("verified_purchase"),
        trim(col("data.review_headline")).alias("review_headline"),
        trim(col("data.review_body")).alias("review_body"),
        trim(col("data.marketplace")).alias("marketplace"),
        to_date("data.review_date").alias("event_date"),
        col("data.ts").cast(TimestampType()).alias("event_ts"),
    )
    .filter((col("star_rating").isNotNull()) & (col("star_rating") >= 1) & (col("star_rating") <= 5))
    .filter((col("helpful_votes").isNotNull()) & (col("total_votes").isNotNull()) & (col("helpful_votes") <= col("total_votes")))
    .dropDuplicates(["review_id"])
)

query = (
    cleaned.select(
        lit("amazon-reviews-raw").alias("source_topic"),
        col("event_date"),
        col("review_id").alias("event_id"),
        col("payload"),
        current_timestamp().alias("ingested_at"),
    )
    .writeStream
    .format("org.apache.spark.sql.cassandra")
    .option("keyspace", "nl2pipeline")
    .option("table", "processed_events")
    .option("checkpointLocation", "/tmp/spark-checkpoints/nl2pipeline/processed_events")
    .outputMode("append")
    .start()
)

query.awaitTermination()
