from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, window, count, lag, expr, lit
from pyspark.sql.types import StructType, StructField, StringType, TimestampType, DoubleType, IntegerType, BooleanType
from pyspark.sql.window import Window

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
    .withWatermark("event_ts", "1 week")
    .groupBy(window(col("event_ts"), "1 week"), col("country"))
    .agg(count("event_id").alias("event_count"))
    .select(
        lit("gdelt-events-raw").alias("source_topic"),
        col("window.start").alias("window_start"),
        col("country").alias("group_key"),
        col("event_count"),
        col("window.end").alias("window_end"),
    )
)

window_spec = Window.partitionBy("group_key").orderBy("window_start")

result = (
    agg.withColumn("prev_event_count", lag("event_count").over(window_spec))
    .withColumn("metric_value", expr("((event_count - prev_event_count) / prev_event_count) * 100"))
    .select(
        col("source_topic"),
        col("window_start"),
        col("group_key"),
        lit("weekly_event_count_change").alias("metric_name"),
        col("metric_value"),
        col("window_end"),
    )
)

query = (
    result.writeStream
    .format("org.apache.spark.sql.cassandra")
    .option("keyspace", "nl2pipeline")
    .option("table", "aggregated_results")
    .option("checkpointLocation", "/tmp/spark-checkpoints/nl2pipeline/aggregated_results_weekly_change")
    .outputMode("append")
    .start()
)

query.awaitTermination()
