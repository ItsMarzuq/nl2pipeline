from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp, from_json, lit, to_date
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

filtered = parsed.filter(
    (col("data.review_date").isNotNull()) &
    (col("data.verified_purchase") == "Y")
)

query = (
    filtered.select(
        lit("amazon-reviews-raw").alias("source_topic"),
        to_date(col("data.review_date"), "M d, yyyy").alias("event_date"),
        col("data.review_id").alias("event_id"),
        col("payload"),
        current_timestamp().alias("ingested_at"),
    )
    .writeStream
    .format("org.apache.spark.sql.cassandra")
    .option("keyspace", "amazon_reviews")
    .option("table", "verified_reviews")
    .option("checkpointLocation", "/tmp/spark-checkpoints/nl2pipeline/job_176c48350b")
    .outputMode("append")
    .start()
)

query.awaitTermination()
