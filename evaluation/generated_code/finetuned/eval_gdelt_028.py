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
    length,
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
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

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

# actor1_type1 is event_code — trim and uppercase
# actor2_type1 is country — trim and uppercase
normalized = flat.select(
    col("payload").alias("source_topic"),
    to_date(col("event_date"), "M d, yyyy").alias("event_date"),
    col("event_id").alias("event_id"),
    regexp_replace(trim(col("event_code")), r"^\s+|\s+$", "").upper().alias("actor1_type1"),
    regexp_replace(trim(col("country")), r"^\s+|\s+$", "").upper().alias("actor2_type1"),
    col("lat").fillna(0).alias("lat"),
    col("lon").fillna(0).alias("lon"),
    col("tone").fillna(0).alias("tone"),
    col("num_mentions").fillna(0).alias("num_mentions"),
    col("num_sources").fillna(0).alias("num_sources"),
    col("num_articles").fillna(0).alias("num_articles"),
    col("is_root_event").alias("is_root_event"),
    col("ts").cast("timestamp").alias("event_ts"),
)

query = (
    normalized.writeStream
    .format("org.apache.spark.sql.cassandra")
    .option("keyspace", "nl2pipeline")
    .option("table", "processed_events")
    .option("checkpointLocation", "/tmp/spark-checkpoints/nl2pipeline/job_713845690b")
    .outputMode("append")
    .start()
)

query.awaitTermination()
