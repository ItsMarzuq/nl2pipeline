from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, count, desc, lit
from pyspark.sql.types import StructType, StructField, StringType, TimestampType

spark = (
    SparkSession.builder
    .appName("nl2pipeline_job")
    .config("spark.cassandra.connection.host", "cassandra")
    .getOrCreate()
)

schema = StructType([
    StructField("event_id", StringType(), False),
    StructField("actor1", StringType(), True),
    StructField("actor2", StringType(), True),
    StructField("event_code", StringType(), True),
    StructField("country", StringType(), True),
    StructField("lat", StringType(), True),
    StructField("lon", StringType(), True),
    StructField("tone", StringType(), True),
    StructField("num_mentions", StringType(), True),
    StructField("num_sources", StringType(), True),
    StructField("num_articles", StringType(), True),
    StructField("is_root_event", StringType(), True),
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

filtered = events.filter(col("actor1").isNotNull())

agg = (
    filtered
    .withWatermark("event_ts", "10 minutes")
    .groupBy(col("actor1"))
    .agg(count("event_id").alias("event_count"))
    .orderBy(desc("event_count"))
    .select(
        lit("gdelt-events-raw").alias("source_topic"),
        col("actor1").alias("group_key"),
        lit("event_count").alias("metric_name"),
        col("event_count").cast("float").alias("metric_value"),
        col("event_ts").alias("window_start"),
        col("event_ts").alias("window_end"),
    )
)

query = (
    agg.writeStream
    .format("org.apache.spark.sql.cassandra")
    .option("keyspace", "nl2pipeline")
    .option("table", "aggregated_results")
    .option("checkpointLocation", "/tmp/spark-checkpoints/nl2pipeline/aggregated_results_actor1")
    .outputMode("append")
    .start()
)

query.awaitTermination()
