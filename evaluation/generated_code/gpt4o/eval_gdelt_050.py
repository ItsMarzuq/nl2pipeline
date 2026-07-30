from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, window, avg, count, lit
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType, DateType

spark = (
    SparkSession.builder
    .appName("nl2pipeline_job")
    .config("spark.cassandra.connection.host", "cassandra")
    .getOrCreate()
)

schema = StructType([
    StructField("event_id", StringType(), False),
    StructField("event_date", DateType(), False),
    StructField("event_code", StringType(), True),
    StructField("tone", DoubleType(), True),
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

filtered = events.filter(col("event_code").isin("BUS", "HLH", "SCI", "ENT", "REB", "INS"))

agg = (
    filtered
    .withWatermark("event_ts", "1 day")
    .groupBy(window(col("event_ts"), "1 day"), col("event_code"))
    .agg(
        count("event_id").alias("event_count"),
        avg("tone").alias("avg_tone")
    )
    .select(
        lit("gdelt-events-raw").alias("source_topic"),
        col("window.start").alias("window_start"),
        col("event_code").alias("group_key"),
        lit("event_count").alias("metric_name"),
        col("event_count").cast("float").alias("metric_value"),
        col("window.end").alias("window_end"),
    )
)

query = (
    agg.writeStream
    .format("org.apache.spark.sql.cassandra")
    .option("keyspace", "nl2pipeline")
    .option("table", "aggregated_results")
    .option("checkpointLocation", "/tmp/spark-checkpoints/nl2pipeline/aggregated_results_event_count")
    .outputMode("append")
    .start()
)

agg_tone = (
    filtered
    .withWatermark("event_ts", "1 day")
    .groupBy(window(col("event_ts"), "1 day"), col("event_code"))
    .agg(
        avg("tone").alias("avg_tone")
    )
    .select(
        lit("gdelt-events-raw").alias("source_topic"),
        col("window.start").alias("window_start"),
        col("event_code").alias("group_key"),
        lit("avg_tone").alias("metric_name"),
        col("avg_tone").alias("metric_value"),
        col("window.end").alias("window_end"),
    )
)

query_tone = (
    agg_tone.writeStream
    .format("org.apache.spark.sql.cassandra")
    .option("keyspace", "nl2pipeline")
    .option("table", "aggregated_results")
    .option("checkpointLocation", "/tmp/spark-checkpoints/nl2pipeline/aggregated_results_avg_tone")
    .outputMode("append")
    .start()
)

query.awaitTermination()
query_tone.awaitTermination()
