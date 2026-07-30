from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, window, count, avg, lit, expr
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType, BooleanType, TimestampType, DateType

spark = (
    SparkSession.builder
    .appName("nl2pipeline_job")
    .config("spark.cassandra.connection.host", "cassandra")
    .getOrCreate()
)

schema = StructType([
    StructField("event_id", StringType(), False),
    StructField("event_date", DateType(), False),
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

actor1_events = events.filter(col("actor1").isNotNull())
actor2_events = events.filter(col("actor2").isNotNull())

actor1_agg = (
    actor1_events
    .withWatermark("event_ts", "7 days")
    .groupBy(window(col("event_ts"), "7 days", "1 day"), col("actor1").alias("group_key"))
    .agg(count("event_id").alias("event_count"))
    .select(
        lit("gdelt-events-raw").alias("source_topic"),
        col("window.start").alias("window_start"),
        col("group_key"),
        lit("actor1_event_volume").alias("metric_name"),
        col("event_count").cast("float").alias("metric_value"),
        col("window.end").alias("window_end"),
    )
)

actor2_agg = (
    actor2_events
    .withWatermark("event_ts", "7 days")
    .groupBy(window(col("event_ts"), "7 days", "1 day"), col("actor2").alias("group_key"))
    .agg(count("event_id").alias("event_count"))
    .select(
        lit("gdelt-events-raw").alias("source_topic"),
        col("window.start").alias("window_start"),
        col("group_key"),
        lit("actor2_event_volume").alias("metric_name"),
        col("event_count").cast("float").alias("metric_value"),
        col("window.end").alias("window_end"),
    )
)

actor1_query = (
    actor1_agg.writeStream
    .format("org.apache.spark.sql.cassandra")
    .option("keyspace", "nl2pipeline")
    .option("table", "aggregated_results")
    .option("checkpointLocation", "/tmp/spark-checkpoints/nl2pipeline/actor1_aggregated_results")
    .outputMode("append")
    .start()
)

actor2_query = (
    actor2_agg.writeStream
    .format("org.apache.spark.sql.cassandra")
    .option("keyspace", "nl2pipeline")
    .option("table", "aggregated_results")
    .option("checkpointLocation", "/tmp/spark-checkpoints/nl2pipeline/actor2_aggregated_results")
    .outputMode("append")
    .start()
)

actor1_query.awaitTermination()
actor2_query.awaitTermination()
