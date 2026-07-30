from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, sum as _sum, count, avg, lit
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

filtered = events.filter(col("product_id").isNotNull())

agg = (
    filtered
    .withWatermark("event_ts", "10 minutes")
    .groupBy(col("product_id"))
    .agg(
        count("review_id").alias("review_count"),
        avg("star_rating").alias("average_rating"),
        _sum("helpful_votes").alias("total_helpful_votes")
    )
    .orderBy(col("total_helpful_votes").desc())
    .limit(10)
    .select(
        lit("amazon-reviews-raw").alias("source_topic"),
        col("product_id").alias("group_key"),
        col("review_count").alias("metric_value"),
        lit("review_count").alias("metric_name"),
        col("average_rating"),
        col("total_helpful_votes")
    )
)

query = (
    agg.writeStream
    .format("org.apache.spark.sql.cassandra")
    .option("keyspace", "nl2pipeline")
    .option("table", "aggregated_results")
    .option("checkpointLocation", "/tmp/spark-checkpoints/nl2pipeline/aggregated_results_top_products")
    .outputMode("append")
    .start()
)

query.awaitTermination()
