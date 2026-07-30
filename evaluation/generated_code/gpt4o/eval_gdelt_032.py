from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, lit, current_timestamp, to_date
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType, BooleanType, TimestampType

spark = (
    SparkSession.builder
    .appName("nl2pipeline_job")
    .config("spark.cassandra.connection.host", "cassandra")
    .getOrCreate()
)

schema = StructType([
    StructField("event_id", StringType(), False),
    StructField("event_date", StringType(), False),
    StructField("actor1", StringType(), True),
    StructField("actor2", StringType(), True),
    StructField("event_code", StringType(), True),
    StructField("country", StringType(), True),
    StructField("lat", DoubleType(), True),
    StructField("lon", DoubleType(), True),
    StructField("tone", DoubleType(), True),
    StructField("num_mentions", IntegerType(), True),
    StructField("num_sources", IntegerType(), True),
    StructField("num_articles", IntegerType(), True),
    StructField("is_root_event", BooleanType(), True),
    StructField("ts", StringType(), False),
])

raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "gdelt-events-raw")
    .option("startingOffsets", "earliest")
    .load()
)

parsed = raw.select(
    col("value").cast("string").alias("payload"),
    from_json(col("value").cast("string"), schema).alias("data"),
)

cleaned = (
    parsed.select(
        col("data.event_id").alias("event_id"),
        to_date("data.event_date").alias("event_date"),
        col("data.actor1").alias("actor1"),
        col("data.actor2").alias("actor2"),
        col("data.event_code").alias("event_code"),
        col("data.country").alias("country"),
        col("data.lat").alias("lat"),
        col("data.lon").alias("lon"),
        col("data.tone").alias("tone"),
        col("data.num_mentions").alias("num_mentions"),
        col("data.num_sources").alias("num_sources"),
        col("data.num_articles").alias("num_articles"),
        col("data.is_root_event").alias("is_root_event"),
        col("data.ts").cast(TimestampType()).alias("event_ts"),
        col("payload"),
    )
    .filter(col("country").isNotNull())
    .dropDuplicates(["event_id"])
)

query = (
    cleaned.select(
        lit("gdelt-events-raw").alias("source_topic"),
        col("event_date"),
        col("event_id"),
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
