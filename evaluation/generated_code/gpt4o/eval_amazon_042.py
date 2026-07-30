from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, count, lit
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
    StructField("ts", TimestampType(), False),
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
)

filtered = events.filter(col("product_category").isNotNull())

agg = (
    filtered
    .withWatermark("ts", "10 minutes")
    .groupBy(col("product_category"))
    .agg(count("review_id").alias("metric_value"))
    .select(
        lit("amazon-reviews-raw").alias("source_topic"),
        col("product_category").alias("group_key"),
        lit("count_reviews").alias("metric_name"),
        col("metric_value"),
    )
)

query = (
    agg.writeStream
    .format("org.apache.spark.sql.cassandra")
    .option("keyspace", "amazon_reviews")
    .option("table", "category_counts")
    .option("checkpointLocation", "/tmp/spark-checkpoints/nl2pipeline/category_counts")
    .outputMode("append")
    .start()
)

query.awaitTermination()
