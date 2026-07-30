from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, window, count, avg, lit, lag, expr
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType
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

filtered = events.filter(col("event_code").isNotNull())

agg = (
    filtered
    .withWatermark("event_ts", "1 week")
    .groupBy(window(col("event_ts"), "1 week"), col("event_code"))
    .agg(
        count("event_id").alias("event_count"),
        avg("tone").alias("avg_tone")
    )
    .withColumn("prev_event_count", lag("event_count").over(Window.partitionBy("event_code").orderBy("window.start")))
    .withColumn("week_over_week_change", expr("(event_count - prev_event_count) / prev_event_count * 100"))
    .select(
        lit("gdelt-events-raw").alias("source_topic"),
        col("window.start").alias("window_start"),
        col("event_code").alias("group_key"),
        lit("event_volume").alias("metric_name"),
        col("event_count").alias("metric_value"),
        col("window.end").alias("window_end"),
    )
)

query = (
    agg.writeStream
    .format("org.apache.spark.sql.cassandra")
    .option("keyspace", "nl2pipeline")
    .option("table", "aggregated_results")
    .option("checkpointLocation", "/tmp/spark-checkpoints/nl2pipeline/aggregated_results_weekly")
    .outputMode("append")
    .start()
)

query.awaitTermination()
