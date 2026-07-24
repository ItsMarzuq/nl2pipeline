from pyspark.sql import SparkSession
from datetime import datetime

# Initialize Spark session with default configuration
spark = SparkSession.builder \
    .appName("ScientificEventsPipeline") \
    .getOrCreate()

# Define the schema for input events (assuming JSON or similar structured data)
input_schema = """
CREATE TABLE raw_events AS SELECT * FROM json_tuple('events', '[]') 
"""

# Read from Kafka topic: scientific-events-latest
kafka_topic_name = "scientific-events-latest"
raw_df = spark.readStream \
    .format("kafka") \
    .option("subscribe", kafka_topic_name) \
    .load()

# Parse the JSON payload assuming it's in value column as a string array or object list
parsed_events = raw_df.selectExpr(
    "to_json_array(value).getArrayElements AS events"
)

# Filter for scientific and educational actors based on actor_type field
filtered_events = parsed_events.filter("actor_type IN ('Scientist', 'Educator')")

# Select required columns: event_date, country, actor_type, source_url
output_schema_columns = ["event_date", "country", "actor_type", "source_url"]
selected_df = filtered_events.select(*output_schema_columns)

# Write to Cassandra keyspace: scientific_event_archive with table: events_table
cassandra_keyspace_name = "scientific_event_archive"
table_name = "events_table"
schema_definition = f"""
CREATE TABLE IF NOT EXISTS {cassandra_keyspace_name}.{table_name} (
    event_date DATE,
    country VARCHAR(100),
    actor_type STRING,
    source_url STRING,
    PRIMARY KEY ((country, event_date))
) WITH CLUSTERING ORDER BY (event_date ASC);
"""

# Write to Cassandra using Spark Streaming output format for CDC or batch mode if needed. 
# Assuming we are writing in streaming fashion with checkpointing enabled implicitly by StreamWriter
output_sink = selected_df.writeStream \
    .format("cassandra") \
    .option("keyspace", cassandra_keyspace_name) \
    .option("table", table_name) \
    .option("columnMapping", ",".join(output_schema_columns)) \
    .start()

# Start the query to begin processing data in real-time or batch mode depending on input configuration
output_sink.start().awaitTermination()

spark.stop()
