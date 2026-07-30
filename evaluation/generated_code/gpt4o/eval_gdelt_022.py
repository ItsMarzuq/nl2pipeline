from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, lit, count, lag, when
from pyspark.sql.window import Window
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType

spark = (
    SparkSession.builder
    .appName("nl2pipeline_job")
    .config("spark.cassandra.connection.host", "cassandra")
    .getOrCreate()
)

schema = StructType([
    StructField("event_id", StringType(), False),
    StructField("event_date", StringType(), False),
    StructField("event_code", StringType(), True),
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

filtered = events.filter(col("event_code").isin("REB", "INS"))

daily_counts = (
    filtered
    .withWatermark("event_ts", "1 day")
    .groupBy(col("event_date"), col("event_code"))
    .agg(count("event_id").alias("event_count"))
)

window_spec = Window.partitionBy("event_code").orderBy("event_date")

daily_change = (
    daily_counts
    .withColumn("prev_event_count", lag("event_count").over(window_spec))
    .withColumn("day_over_day_change", when(col("prev_event_count").isNotNull(), col("event_count") - col("prev_event_count")).otherwise(None))
    .select(
        lit("gdelt-events-raw").alias("source_topic"),
        col("event_date").alias("window_start"),
        col("event_code").alias("group_key"),
        lit("day_over_day_change").alias("metric_name"),
        col("day_over_day_change").alias("metric_value"),
        col("event_date").alias("window_end"),
    )
)

query = (
    daily_change.writeStream
    .format("org.apache.spark.sql.cassandra")
    .option("keyspace", "nl2pipeline")
    .option("table", "aggregated_results")
    .option("checkpointLocation", "/tmp/spark-checkpoints/nl2pipeline/aggregated_results_daily_change")
    .outputMode("append")
    .start()
)

query.awaitTermination()
