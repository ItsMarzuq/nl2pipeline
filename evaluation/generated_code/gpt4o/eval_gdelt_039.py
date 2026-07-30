from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, window, avg, count, year, weekofyear
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType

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

filtered = events.filter(col("event_code").isNotNull())

agg = (
    filtered
    .withWatermark("event_ts", "1 week")
    .groupBy(window(col("event_ts"), "1 week"), col("event_code"))
    .agg(
        count("event_id").alias("event_count"),
        avg("tone").alias("avg_tone")
    )
    .select(
        col("window.start").alias("window_start"),
        col("event_code").alias("group_key"),
        col("event_count"),
        col("avg_tone"),
        col("window.end").alias("window_end"),
        year("window.start").alias("year"),
        weekofyear("window.start").alias("week")
    )
)

query = (
    agg.writeStream
    .format("parquet")
    .option("path", "/path/to/output/directory")
    .option("checkpointLocation", "/tmp/spark-checkpoints/nl2pipeline/weekly_trends")
    .partitionBy("year", "week")
    .outputMode("append")
    .start()
)

query.awaitTermination()
