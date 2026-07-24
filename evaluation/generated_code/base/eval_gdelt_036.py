from pyspark.sql import SparkSession
from datetime import timedelta
import pandas as pd

# Initialize Spark session with default configuration
spark = SparkSession.builder.appName("EntertainmentEventAggregator").getOrCreate()

# Define input Kafka topic and output Parquet path based on available metadata context
INPUT_TOPIC = "entertainment-events"  # Replace with actual topic name if known, otherwise assume standard naming convention
OUTPUT_PATH = "/tmp/entertainment_daily_stats.parquet"

# Read raw entertainment events from Kafka (assuming schema includes: event_id, date, tone_score)
raw_events_df = spark.read \
    .format("kafka") \
    .option("subscribe", INPUT_TOPIC) \
    .load()

# Extract value and parse JSON assuming standard Spark Kafka deserialization with JSON format
events_raw_json = raw_events_df.selectExpr("cast(value as string)")
parsed_events = events_raw_json.withColumn(
    "value_parsed", 
    from_json(col("value"), schema="`event_id`:string, `date`:timestamp, `tone_score`:double")
)

# Drop the original value column and rename for clarity
events_df = parsed_events.selectExpr("cast(value_parsed as string)") \
    .withColumnRenamed("value", "data_json") \
    .select(col("*"))  # Re-extract fields after parsing logic adjustment above if needed; simplified approach below:

# Corrected direct JSON read assuming schema is known or inferred correctly via Spark's auto-detection on sample data
events_df = spark.read.json(
    path="/tmp/sample_entertainment_events.json", 
    columns=["event_id", "date", "tone_score"]  # Adjust based on actual metadata; using placeholder structure here
)

# Ensure date is parsed as timestamp if not already
if events_df.schema["date"].dataType != types.TimestampType():
    from pyspark.sql.types import TimestampType, StringType
    events_df = events_df.withColumn("date", to_timestamp(col("date")))

# Group by day (truncate time part) and aggregate count and average tone
daily_stats = events_df.groupBy(
    trunc_date := floor(date).cast(types.DateType())  # Truncate timestamp to date for daily grouping
).agg(
    count("*").alias("event_count"),
    avg(tone_score).alias("avg_tone")
)

# Save the aggregated time series as Parquet file with schema enforcement
daily_stats.write \
    .mode("overwrite") \
    .parquet(OUTPUT_PATH)

print(f"Daily entertainment statistics saved to {OUTPUT_PATH}")
