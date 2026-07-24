from pyspark.sql import SparkSession
from pyspark.sql.functions import col, countDistinct

# Initialize Spark session (adjust configuration as needed for your environment)
spark = SparkSession.builder \
    .appName("RemoveDuplicateEvents") \
    .getOrCreate()

# Assume the input DataFrame is named 'events' and contains a column 'global_event_id'.
# If reading from Kafka, Cassandra, or another source, replace this line with appropriate read operations.
# Example for Spark Streaming (Kafka): 
# events = spark.readStream.format("kafka").option("subscribe", "your_topic_name").load()

# Example for batch processing:
# events_df = spark.read.csv("path/to/events.csv") # Adjust based on actual source and schema

# Filter out duplicate rows where 'global_event_id' is not unique, keeping only the first occurrence.
unique_events = events.filter(countDistinct(col("global_event_id")).over(order_by=col("global_event_id").asc()) == 1)

# Save or stream the result (adjust destination based on requirements).
# Example for writing to Cassandra:
# from pyspark.sql.functions import col, lit
# unique_events.write \
#     .format("cassandra") \
#     .option("keyspace", "your_keyspace_name") \
#     .option("table", "events_table") \
#     .mode("overwrite") \
#     .save()

# Example for writing to Kafka:
# unique_events.writeStream \
#     .format("kafka") \
#     .outputMode("append") \
#     .option("topic", "unique_events_topic") \
#     .start(...) # Configure bootstrap servers, etc.

# Stop the stream if applicable (remove this block for batch processing)
# unique_events.writeStream.stop()

spark.stop()
