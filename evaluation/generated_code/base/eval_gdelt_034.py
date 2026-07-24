from pyspark.sql import SparkSession
import os

# Initialize Spark session with default configuration
spark = SparkSession.builder \
    .appName("GDELT_Sports_Actors_Parquet") \
    .getOrCreate()

# Define the Kafka topic for GDELT events (adjust based on actual metadata if provided)
kafka_topic_name = "gdeltevents"

# Read raw JSON data from Kafka into a DataFrame
raw_df = spark.read.format("json").option("multiline", "true").load(kafka_topic_name)

# Filter rows where the actor is 'ATH' (Athletes/People involved in sports contexts as per GDELT schema conventions for ATH actors)
sports_actors_df = raw_df.filter(raw_df["actor"] == "ATH")

# Select relevant columns typically present in GDELT events: event_id, timestamp, text, country_code, actor_type
selected_columns = ["event_id", "timestamp", "text", "country_code", "actor_type"]
sports_actors_selected_df = sports_actors_df.select(*selected_columns)

# Write the filtered and selected data to a Parquet dataset in HDFS or local storage (adjust path as needed based on environment metadata if provided)
output_path = "/data/gdeltsportsath.parquet"  # Replace with actual output directory from metadata if available
sports_actors_selected_df.write.mode("overwrite").parquet(output_path)

# Stop the Spark session after completion
spark.stop()
