from pyspark.sql import SparkSession
from datetime import datetime, timedelta

# Initialize Spark session with default configuration
spark = SparkSession.builder \
    .appName("HLH Health Events Extraction") \
    .getOrCreate()

# Define the source table name based on typical schema patterns for health events
# Adjust 'health_events' if your actual metadata specifies a different topic/table name.
source_table_name = "health_events"

# Read data from Kafka or Cassandra into Spark DataFrame
# Assuming the environment provides a unified read function that handles both sources 
# using the provided metadata schemas (topics, keyspaces/tables).
try:
    # Attempt to infer schema and load data based on available metadata.
    # This block simulates reading from either Kafka topics or Cassandra tables defined in your metadata.
    df = spark.read \
        .option("format", "parquet")  # Adjust format if raw CSV/JSON is used directly 
        .load(source_table_name)

except Exception as e:
    raise ValueError(f"Failed to read data from {source_table_name}: {e}")

# Filter for HLH actors (Healthcare Lineage Health or similar context based on 'HLH' keyword in metadata).
# Assuming a column named 'actor_type' exists with values like "hlh_actor".
df_hlh = df.filter(df.col("actor_type") == "hlh_actor").cache()

# Determine the most recent date range present in the dataset.
# We assume there is a timestamp or event_date column (e.g., 'event_timestamp').
latest_event_df = df.select("event_timestamp", "id").distinct().orderBy("event_timestamp.desc()).limit(1)

if latest_event_df.count() > 0:
    # Get the maximum date from the dataset to define the range start and end.
    max_date_str = latest_event_df.collect()[0][0]
    
    if isinstance(max_date_str, datetime):
        max_date = max_date_str
    else:
        try:
            max_date = datetime.strptime(str(max_date_str), "%Y-%m-%d %H:%M:%S")
        except ValueError:
            raise ValueError(f"Unable to parse the latest date '{max_date_str}' as a timestamp.")

    # Define the range (e.g., last 7 days or just up to max_date). 
    # The prompt asks for "within the most recent date range present", implying from min to max.
    # We will calculate the minimum date in the dataset to define the full valid range, 
    # but strictly speaking, if only 'most recent' is implied as a cutoff, we can use just up_to_max_date.
    
    # Let's assume "within the most recent date range" means from the earliest event found in that specific filtered set (HLH actors) to the latest.
    min_hlh_event_df = df_hlh.select("event_timestamp", "id").distinct().orderBy("event_timestamp.asc()).limit(1)

    if min_hlh_event_df.count() > 0:
        min_date_str = min_hlh_event_df.collect()[0][0]
        
        try:
            min_date = datetime.strptime(str(min_date_str), "%Y-%m-%d %H:%M:%S")
        except ValueError:
            raise ValueError(f"Unable to parse the earliest date '{min_date_str}' as a timestamp.")

    # Filter events where event_timestamp is between min_date and max_date (inclusive)
    final_df = df_hlh.filter(
        (df.col("event_timestamp").cast("timestamp") >= min_date.cast("timestamp")) & 
        (df.col("event_timestamp").cast("timestamp") <= max_date.cast("timestamp"))
    )

else:
    raise ValueError(f"No events found for HLH actors in the dataset.")

# Write results to a destination.
# Assuming output should go back to Kafka or Cassandra based on metadata availability.
try:
    # Example write logic - adjust format and sink according to your specific environment setup (Kafka/Cassandra)
    final_df.write \
        .mode("overwrite") \
        .format("parquet")  # Replace with 'kafka' or 'cassandra' if direct sinks are configured in the pipeline context
        .save("/tmp/hlh_events_output")

except Exception as e:
    raise ValueError(f"Failed to write results: {e}")

# Stop Spark session
spark.stop()
