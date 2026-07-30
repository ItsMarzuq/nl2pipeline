from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, sum as _sum, count, avg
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

agg = (
    events
    .groupBy("product_id")
    .agg(
        _sum("helpful_votes").alias("total_helpful_votes"),
        count("review_id").alias("review_count"),
        avg("star_rating").alias("average_rating")
    )
    .orderBy(col("total_helpful_votes").desc())
    .limit(10)
)

query = (
    agg.writeStream
    .format("parquet")
    .option("path", "/tmp/spark-output/amazon_reviews_top_products")
    .option("checkpointLocation", "/tmp/spark-checkpoints/nl2pipeline/amazon_reviews_top_products")
    .outputMode("complete")
    .start()
)

query.awaitTermination()
