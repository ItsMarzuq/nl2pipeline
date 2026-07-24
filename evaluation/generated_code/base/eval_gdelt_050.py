from pyspark.sql import SparkSession
import pandas as pd
from datetime import datetime, timedelta
# Assuming these schemas are defined in the environment metadata or standard monitoring datasets
# If specific column names differ from this assumption based on actual Kafka/Cassandra schema definitions:
# BUS columns: bus_id, event_time, category, tone_score (float)
# HLH columns: hlh_id, event_time, category, tone_score (float)
# SCI columns: sci_id, event_time, category, tone_score (float)
# ENT columns: ent_id, event_time, category, tone_score (float)
# REB columns: reb_id, event_time, category, tone_score (float)
# INS columns: ins_id, event_time, category, tone_score (float)

spark = SparkSession.builder \
    .appName("MultiCategoryDailyMonitoringPipeline") \
    .getOrCreate()

df_raw = spark.read.format("kafka").option("subscribe", "monitoring-events-raw").load()

# Convert Kafka timestamp to string for easier processing if needed, though usually handled by Spark
from pyspark.sql.functions import col, current_timestamp, count_avg, avg, when, lit

# Define the list of categories based on user request: BUS, HLH, SCI, ENT, REB, INS
categories = ["BUS", "HLH", "SCI", "ENT", "REB", "INS"]

# Assuming raw data is already filtered or joined by category in a single stream for simplicity 
# In a real scenario with separate Kafka topics per entity type, we would union them first.
# Here we assume df_raw contains all events from the specified entities with columns:
# source_entity (string), event_time (timestamp), tone_score (double)

df_processed = df_raw.select(
    col("source_entity").alias("entity_type"), 
    col("event_time").cast("timestamp").alias("event_time"), 
    col("tone_score")
).filter(col("entity_type").isin(categories)) \
 .withColumn("category", when((col("entity_type") == "BUS"), lit("BUS"))\
                          .when((col("entity_type") == "HLH"), lit("HLH"))\
                          .when((col("entity_type") == "SCI"), lit("SCI"))\
                          .when((col("entity_type") == "ENT"), lit("ENT"))\
                          .when((col("entity_type") == "REB"), lit("REB"))\
                          .otherwise(lit("INS"))) \ # Defaulting INS if not explicitly handled above or vice versa logic

# Group by category and calculate daily metrics (assuming event_time is the grouping key for 'daily')
df_daily = df_processed.groupBy(
    col("category"), 
    col("event_time").floor("day")  # Groups events into days based on timestamp
).agg(
    count("*").alias("event_count"),
    avg(col("tone_score")).alias("avg_tone")
)

# Ensure the output schema matches Cassandra expectations: category, daily_date (string), event_count, avg_tone
df_daily = df_daily.selectExpr("category", "cast(event_time as string).toString()", "event_count", "avg_tone") \
                   .withColumnRenamed("daily_date", "date")

# Write to Cassandra using Spark's JDBC connector or Databricks SQL if available. 
# Assuming standard Apache Kafka/Cassandra integration via PySpark with a configured connection pool.
df_daily.write.format("cassandra").option("connection.url", "jdbc:cassandra://localhost:9042/monitoring_db") \
              .option("keyspace.name", "daily_monitoring_table") \
              .option("table.name", "multi_category_events") \
              .mode("append") \
              .save()

spark.stop()
