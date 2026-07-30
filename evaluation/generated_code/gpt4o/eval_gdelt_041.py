from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, window, count, avg, sum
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

events = (
    raw.select(from_json(col("value").cast("string"), schema).alias("data"))
    .select("data.*")
    .withColumn("event_ts", col("ts").cast(TimestampType()))
)

filtered = events.filter(col("country").isNotNull())

agg = (
    filtered
    .withWatermark("event_ts", "10 minutes")
    .groupBy(window(col("event_ts"), "1 hour"), col("country"))
    .agg(
        count("event_id").alias("event_volume"),
        sum((col("event_code").startswith("14")).cast("int")).alias("violent_event_count"),
        avg("tone").alias("average_tone")
    )
    .select(
        col("window.start").alias("window_start"),
        col("country").alias("action_country"),
        col("event_volume"),
        col("violent_event_count"),
        col("average_tone"),
        col("window.end").alias("window_end"),
    )
)

query = (
    agg.writeStream
    .format("parquet")
    .option("path", "/path/to/output/directory")
    .option("checkpointLocation", "/tmp/spark-checkpoints/nl2pipeline/parquet_output")
    .outputMode("append")
    .start()
)

query.awaitTermination()
