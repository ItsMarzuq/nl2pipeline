from pyspark.sql import SparkSession
import pandas as pd
from datetime import datetime, timedelta
# Assuming the following metadata is available in your environment:
# Kafka Topic: 'science_health_events' with schema (event_id: string, timestamp: long, event_type: string)
# Cassandra Keyspace: 'health_monitor', Table: 'daily_summaries', Columns: ('date': text, 'total_count': int, 'avg_tone_score': double)

spark = SparkSession.builder \
    .appName("ScienceHealthDailySummary") \
    .getOrCreate()

df_events = spark.read.format("kafka").option("subscribe", "science_health_events\0").load()

# Convert timestamp to string for grouping and ensure event_type is clean
from pyspark.sql.functions import col, lit, concat_ws, current_date, round_ as r
current_day_str = str(current_date())

df_processed = df_events.select(
    col("value"), 
    col("timestamp").cast("long")
).withColumnRenamed("value", "event_data_json") \
  .selectExpr("to_json(event_data_json) as json_value", current_day_str.alias("date"))

# Parse JSON to extract event_type (assuming schema: {"event_id": "...", "timestamp": ..., "event_type": "..."})
df_parsed = df_processed.select(
    col("json_value").asStruct(["event_id", "timestamp", "event_type"]).alias("parsed")
)

# Calculate daily statistics using window functions or aggregation
from pyspark.sql.functions import count, avg, to_json, collect_list, concat_ws, current_date as cdate

daily_stats = df_parsed.groupBy(cdate()).agg(
    count("*").alias("total_count"), 
    # Assuming tone is derived from event_type mapping: 'positive'->1.0, 'neutral'->0.5, 'negative'->-1.0
    avg(r(col("event_type") == "positive" - r(col("event_type") == "negative"))).alias("avg_tone_score") # Simplified logic for demo; replace with actual tone extraction if available in schema
)

# Write to Cassandra using Spark JDBC or DataFramesWriter (assuming driver is configured)
daily_stats.write \
    .format("cassandra") \
    .option("keyspace", "health_monitor") \
    .option("table", "daily_summaries") \
    .mode("append") \
    .save()

spark.stop()
