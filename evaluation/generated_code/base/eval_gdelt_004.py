from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, when, countDistinct

# Initialize Spark session with default configuration
spark = SparkSession.builder \
    .appName("BusinessEventToneAnalysis") \
    .getOrCreate()

# Define the input Kafka topic and output Cassandra keyspace/table for demonstration purposes.
# In a real environment, replace these placeholders with actual metadata values provided by your system.
INPUT_TOPIC = "business_events_stream"
OUTPUT_KEYSPACE = "analytics_business_tones"
OUTPUT_TABLE_NAME = "negative_bus_event_summary"

# Read data from Kafka into DataFrame
df_raw = spark.readStream \
    .format("kafka") \
    .option("subscribe", INPUT_TOPIC) \
    .load()

# Parse the JSON payload assuming it's in value.json format (common for Spark Structured Streaming with Kafka)
df_events = df_raw.selectExpr(
    "to_json(value).get('event_id') as event_id",
    "to_json(value).get('actor_type') as actor_type",
    "to_json(value).get('tone_score') as tone_score"
)

# Filter events where at least one actor type is 'BUS' and average tone score indicates negative sentiment.
# Assuming a predefined threshold for negative tone (e.g., < 0), adjust based on your specific schema definition if needed.
df_filtered = df_events.filter(col("actor_type") == "BUS").withColumn(
    "is_negative", 
    when(avg(col("tone_score")) < 0, True).otherwise(False)
)

# Aggregate to find events with negative average tone per event_id (if multiple rows exist for same event) or simply count distinct actors if needed.
df_summary = df_filtered.groupBy(
    col("event_id"), 
    col("actor_type")
).agg(
    avg(col("tone_score")).alias("avg_tone"),
    countDistinct("*").alias("total_actors")
).filter(col("avg_tone") < 0)

# Write the result to Cassandra using Spark Streaming's Sink mechanism.
# Replace 'cassandra' with your actual connector name if different, and ensure schema matches OUTPUT_TABLE_NAME columns.
df_summary.writeStream \
    .format("cassandra") \
    .option("connection-url", "your_cassandra_connection_string_here") \
    .option("keyspace", OUTPUT_KEYSPACE) \
    .option("table", OUTPUT_TABLE_NAME) \
    .outputMode("append") \
    .start()

# Trigger the stream to start processing immediately (for interactive mode or initial batch).
df_summary.writeStream.start().awaitTermination()
