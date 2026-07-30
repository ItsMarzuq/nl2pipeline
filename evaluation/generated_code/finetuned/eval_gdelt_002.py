from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    abs,
    array_contains,
    coalesce,
    col,
    concat,
    concat_ws,
    current_timestamp,
    date_format,
    dayofweek,
    from_json,
    isnan,
    lit,
    lower,
    month,
    regexp_replace,
    round,
    size,
    split,
    substring,
    to_date,
    trim,
    upper,
    when,
    year,
)
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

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

parsed = raw.select(
    col("value").cast("string").alias("payload"),
    from_json(col("value").cast("string"), schema).alias("data"),
)

flat = parsed.select("payload", "data.*")

# actor1 is the primary actor field for this dataset
# event_date feeds processed_events.event_date (a partition-key column)
# so a null there is rejected at write time
filtered = flat.filter(
    col("event_date").isNotNull() &
    ((col("actor1").isNotNull() & (lower(col("actor1")) == "scientific")) |
     (col("actor2").isNotNull() & (lower(col("actor2")) == "educational")))
)

query = (
    filtered.select(
        lit("gdelt-events-raw").alias("source_topic"),
        to_date("event_date", "M d, yyyy").alias("event_date"),
        col("event_id").alias("event_id"),
        col("payload"),
        current_timestamp().alias("ingested_at"),
    )
    .writeStream
    .format("org.apache.spark.sql.cassandra")
    .option("keyspace", "nl2pipeline")
    .option("table", "processed_events")
    .option("checkpointLocation", "/tmp/spark-checkpoints/nl2pipeline/job_1738546093")
    .outputMode("append")
    .start()
)

query.awaitTermination()
