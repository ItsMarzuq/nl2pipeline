from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, window, count, avg, year, month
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
    .withColumn("event_ts", col("ts").cast(TimestampType()))
)

filtered = events.filter(col("review_date").isNotNull())

agg = (
    filtered
    .withWatermark("event_ts", "1 month")
    .groupBy(window(col("event_ts"), "1 month"), year("event_ts").alias("year"), month("event_ts").alias("month"))
    .agg(
        count("review_id").alias("review_count"),
        avg("star_rating").alias("average_rating")
    )
    .select(
        col("window.start").alias("window_start"),
        col("year"),
        col("month"),
        col("review_count"),
        col("average_rating"),
        col("window.end").alias("window_end"),
    )
)

query = (
    agg.writeStream
    .format("parquet")
    .option("path", "/path/to/output/directory")
    .option("checkpointLocation", "/tmp/spark-checkpoints/nl2pipeline/monthly_review_counts")
    .partitionBy("year", "month")
    .outputMode("append")
    .start()
)

query.awaitTermination()
