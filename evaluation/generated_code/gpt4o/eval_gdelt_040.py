from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_date, expr
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType, BooleanType, TimestampType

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
    from_json(col("value").cast("string"), schema).alias("data")
).select("data.*")

cleaned = (
    parsed
    .withColumn("event_date", to_date("event_date"))
    .withColumn("ts", col("ts").cast(TimestampType()))
    .filter(col("event_date").isNotNull())
    .filter(expr("actor1 rlike '^[A-Za-z0-9]*$' OR actor1 IS NULL"))
    .filter(expr("actor2 rlike '^[A-Za-z0-9]*$' OR actor2 IS NULL"))
    .dropDuplicates(["event_id"])
)

query = (
    cleaned.writeStream
    .format("parquet")
    .option("path", "/path/to/output/parquet")
    .option("checkpointLocation", "/tmp/spark-checkpoints/nl2pipeline/cleaned_parquet")
    .outputMode("append")
    .start()
)

query.awaitTermination()
