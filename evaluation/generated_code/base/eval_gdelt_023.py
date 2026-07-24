from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, row_number, lead, when, desc
import pandas as pd

# Initialize Spark session (assuming standard configuration)
spark = SparkSession.builder.appName("ActorCategoryEventVolumeRollingAvg").getOrCreate()

# Define the input DataFrame schema based on typical event data structure. 
# Adjust column names if they differ from metadata: actor_category_id, timestamp, volume
input_df = spark.read.parquet("/path/to/input/data")  # Replace with actual path or source (e.g., Kafka stream)

if "actor_category" not in input_df.columns and "actor_category_id" not in input_df.columns:
    raise ValueError("Input DataFrame must contain an 'actor_category' column.")

# Ensure timestamp is parsed correctly if it's a string
input_df = input_df.withColumn(
    "timestamp", 
    col(input_df["timestamp"].cast("string")).to_timestamp()  # Adjust based on actual format
)

# Group by actor category and calculate the seven-day rolling average of volume.
# We assume 'volume' is the numeric column representing event count per day or period.
rolling_avg_result = input_df.groupBy(
    col(input_df.columns[0] if "actor_category" in input_df.columns else "actor_category_id")  # Use correct category column name
).agg(
    avg(col("volume")).alias("avg_volume_7d"),
    row_number().over(Window.orderBy(desc(col("timestamp"))))
)

# Flag unusually large increases by comparing the current day's volume to the previous seven-day average.
flagged_df = rolling_avg_result.withColumn(
    "is_unusual_increase", 
    when((col(input_df.columns[0] if "actor_category" in input_df.columns else "actor_category_id") == col("category")) & (col("volume") > 1.5 * avg(col("avg_volume_7d")).over(Window.partitionBy(col(input_df.columns[0] if "actor_category" in input_df.columns else "actor_category_id"), order_by(desc(col("timestamp"))))))),
    True, 
    False).select(
    col(input_df.columns[0] if "actor_category" in input_df.columns else "actor_category_id").alias("category"),
    col("volume").alias("current_volume"),
    avg(col("avg_volume_7d")).over(Window.partitionBy(col(input_df.columns[0] if "actor_category" in input_df.columns else "actor_category_id"), order_by(desc(col("timestamp"))))).alias("rolling_avg_7d"),
    col("is_unusual_increase").alias("flagged")
)

# Write the result to a Kafka topic or Cassandra table as per metadata requirements.
# Assuming output configuration is available via variables: kafka_topic, cassandra_keyspace, etc.
output_config = {
    "kafka": {"topic": "actor_event_flags", "bootstrap_servers": "localhost:9092"},
    "cassandra": {"keyspace": "event_monitoring_db", "table": "flagged_actor_events"}
}

if output_config.get("kafka"):
    flagged_df.write.format("org.apache.spark.kafka").option("topic", output_config["kafka"]["topic"]).save()
elif output_config.get("cassandra"):
    # Note: Cassandra integration requires specific driver setup and connection details. 
    # This is a placeholder for the actual write operation using pyspark.sql.cassandra or similar connector.
    flagged_df.write.format("com.datastax.spark").option("keyspace", output_config["cassandra"]["keyspace"]).save()

# Stop Spark session if needed (optional in production)
spark.stop()
