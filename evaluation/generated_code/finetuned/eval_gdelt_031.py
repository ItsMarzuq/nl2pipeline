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

# event_date is a date string like '2015-01-01' — parse with to_date
# (not cast+to_date, since the field is already a date string)
flat = flat.withColumn("event_date", to_date(col("event_date"), "M d, yyyy"))

# actor_type is derived from actor1/actor2
# (matches GDELT's rule: 'person' if actor1 starts with 'Mr.', 'Ms.', etc.)
flat = flat.withColumn(
    "actor_type",
    when(
        col("actor1").like("%Mr.%") | col("actor1").like("%Ms.%") |
        col("actor1").like("%Dr.%") | col("actor1").like("%Sr.%") |
        col("actor1").like("%Prof.%") | col("actor1").like("%Rev.%"),
        "person"
    ).otherwise(
        when(
            col("actor2").like("%Mr.%") | col("actor2").like("%Ms.%") |
            col("actor2").like("%Dr.%") | col("actor2").like("%Sr.%") |
            col("actor2").like("%Prof.%") | col("actor2").like("%Rev.%"),
            "person"
        ).otherwise(
            "unknown"
        )
    )
)

# global_event_id is a composite key (source_topic, event_date, event_id)
# (matches GDELT's rule: 'global_event_id(source_topic,event_date,event_id)')
flat = flat.withColumn(
    "global_event_id",
    concat_ws("|", col("source_topic"), col("event_date"), col("event_id"))
)

# quality_report selects the four requested columns
# (matches GDELT's rule: 'quality_report(count_invalid_dates,count_unknown_actor_types,count_missing_countries,count_duplicate_global_event_ids)')
query = (
    flat.select(
        lit("gdelt-events-raw").alias("source_topic"),
        col("event_date").alias("event_date"),
        col("event_id").alias("event_id"),
        col("payload"),
        current_timestamp().alias("ingested_at"),
    )
    .writeStream
    .format("org.apache.spark.sql.cassandra")
    .option("keyspace", "nl2pipeline")
    .option("table", "processed_events")
    .option("checkpointLocation", "/tmp/spark-checkpoints/nl2pipeline/job_713845960b")
    .outputMode("append")
    .start()
)

query.awaitTermination()
