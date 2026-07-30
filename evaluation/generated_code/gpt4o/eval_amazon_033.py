from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, count, when, lit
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
    from_json(col("value").cast("string"), schema).alias("data")
).select("data.*")

data_quality_summary = (
    parsed
    .select(
        count(when(col("product_id").isNull(), 1)).alias("missing_product_ids"),
        count(when((col("star_rating") < 1) | (col("star_rating") > 5), 1)).alias("invalid_ratings"),
        count(when(col("review_date").isNull(), 1)).alias("invalid_dates"),
        count(when(col("helpful_votes") > col("total_votes"), 1)).alias("impossible_helpful_votes")
    )
    .select(
        lit("amazon-reviews-raw").alias("source_topic"),
        col("missing_product_ids"),
        col("invalid_ratings"),
        col("invalid_dates"),
        col("impossible_helpful_votes")
    )
)

query = (
    data_quality_summary.writeStream
    .format("org.apache.spark.sql.cassandra")
    .option("keyspace", "nl2pipeline")
    .option("table", "aggregated_results")
    .option("checkpointLocation", "/tmp/spark-checkpoints/nl2pipeline/data_quality_summary")
    .outputMode("append")
    .start()
)

query.awaitTermination()
