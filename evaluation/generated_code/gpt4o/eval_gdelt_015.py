from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, count, avg, sum, lit
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType, BooleanType, TimestampType, DateType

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
    .withColumn("event_date", col("event_date").cast(DateType()))
)

filtered = events.filter(col("event_date").isNotNull())

agg = (
    filtered
    .withWatermark("event_ts", "1 day")
    .groupBy(col("event_date"))
    .agg(
        count("event_id").alias("total_event_count"),
        avg("tone").alias("average_tone"),
        sum((col("event_code").startswith("19")).cast("int")).alias("violent_event_count")
    )
    .select(
        lit("gdelt-events-raw").alias("source_topic"),
        col("event_date").alias("window_start"),
        lit("daily_summary").alias("group_key"),
        lit("total_event_count").alias("metric_name"),
        col("total_event_count").cast("float").alias("metric_value"),
        col("event_date").alias("window_end")
    )
)

query = (
    agg.writeStream
    .format("org.apache.spark.sql.cassandra")
    .option("keyspace", "nl2pipeline")
    .option("table", "aggregated_results")
    .option("checkpointLocation", "/tmp/spark-checkpoints/nl2pipeline/aggregated_results_daily_summary")
    .outputMode("append")
    .start()
)

query.awaitTermination()
