from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, when, lit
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

enriched = parsed.withColumn(
    "sentiment",
    when(col("star_rating") >= 4, "positive")
    .when(col("star_rating") == 3, "neutral")
    .otherwise("negative")
)

query = (
    enriched.writeStream
    .format("parquet")
    .option("path", "/path/to/save/parquet")
    .option("checkpointLocation", "/tmp/spark-checkpoints/nl2pipeline/enriched_reviews")
    .outputMode("append")
    .start()
)

query.awaitTermination()
