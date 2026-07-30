from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, count, expr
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

invalid_dates = events.filter(col("event_date").isNull()).agg(count("*").alias("invalid_dates_count"))
unknown_actors = events.filter(col("actor1").isNull() & col("actor2").isNull()).agg(count("*").alias("unknown_actors_count"))
missing_countries = events.filter(col("country").isNull()).agg(count("*").alias("missing_countries_count"))
duplicate_event_ids = events.groupBy("event_id").agg((count("*") > 1).cast("int").alias("is_duplicate")).filter(col("is_duplicate") == 1).agg(count("*").alias("duplicate_event_ids_count"))

quality_report = invalid_dates.crossJoin(unknown_actors).crossJoin(missing_countries).crossJoin(duplicate_event_ids)

query = (
    quality_report.writeStream
    .format("org.apache.spark.sql.cassandra")
    .option("keyspace", "nl2pipeline")
    .option("table", "aggregated_results")
    .option("checkpointLocation", "/tmp/spark-checkpoints/nl2pipeline/quality_report")
    .outputMode("append")
    .start()
)

query.awaitTermination()
