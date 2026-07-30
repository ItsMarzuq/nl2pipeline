from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, window, avg, lit
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType

spark = (
    SparkSession.builder
    .appName("nl2pipeline_job")
    .config("spark.cassandra.connection.host", "cassandra")
    .getOrCreate()
)

schema = StructType([
    StructField("event_id", StringType(), False),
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

filtered = events.filter(col("event_code").isNotNull() & (col("event_code").startswith("SCI") | col("event_code").startswith("HEA")))

agg = (
    filtered
    .withWatermark("event_ts", "1 week")
    .groupBy(window(col("event_ts"), "1 week"), col("event_code"))
    .agg(avg("tone").alias("metric_value"))
    .select(
        lit("gdelt-events-raw").alias("source_topic"),
        col("window.start").alias("window_start"),
        col("event_code").alias("group_key"),
        lit("avg_tone").alias("metric_name"),
        col("metric_value"),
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
