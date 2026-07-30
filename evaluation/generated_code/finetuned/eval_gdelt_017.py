from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, from_json, lit, sum, window
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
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

events = (
    raw.select(from_json(col("value").cast("string"), schema).alias("data"))
    .select("data.*")
    .withColumn("event_ts", col("ts").cast(TimestampType()))
)

filtered = events.filter(
    (col("actor1").isNotNull()) &
    (col("actor2").isNotNull()) &
    (col("country").isNotNull())
)

domestic = filtered.filter(
    (col("actor1.country") == col("actor2.country")) &
    (col("actor1.country") != None)
)

cross_border = filtered.filter(
    (col("actor1.country") != col("actor2.country")) &
    (col("actor1.country") != None)
)

agg_domestic = (
    domestic
    .withWatermark("event_ts", "10 minutes")
    .groupBy(window(col("event_ts"), "1 hour"), col("actor1.country"))
    .agg(
        sum(col("num_mentions")).alias("metric_value"),
        avg(col("tone")).alias("metric_name"),
    )
)

agg_cross_border = (
    cross_border
    .withWatermark("event_ts", "10 minutes")
    .groupBy(window(col("event_ts"), "1 hour"), col("actor1.country"))
    .agg(
        sum(col("num_mentions")).alias("metric_value"),
        avg(col("tone")).alias("metric_name"),
    )
)

query = (
    agg_domestic.unionAllByName(agg_cross_border)
    .writeStream
    .format("org.apache.spark.sql.cassandra")
    .option("keyspace", "nl2pipeline")
    .option("table", "aggregated_results")
    .option("checkpointLocation", "/tmp/spark-checkpoints/nl2pipeline/job_138457690b")
    .outputMode("append")
    .start()
)

query.awaitTermination()
