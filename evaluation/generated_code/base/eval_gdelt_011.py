from pyspark.sql import SparkSession

# Initialize Spark session with default configuration
spark = SparkSession.builder \
    .appName("EventCountByCountry") \
    .getOrCreate()

# Assume a DataFrame named 'events' exists in the environment 
# containing at least columns: ['action_country'] and an event identifier column (e.g., 'event_id')
# If no schema is provided, we infer it from existing data or assume standard structure.
# This code assumes the 'events' dataframe has been loaded previously with relevant schemas.

# Filter out any rows where action_country might be null to ensure accurate counting
filtered_events = events.filter(events.action_country.isNotNull())

# Group by action_country and count the number of events for each country
event_counts_by_country = filtered_events.groupBy("action_country").count()

# Display or save the result as needed. 
# For example, saving to a CSV file in Parquet format:
event_counts_by_country.write.mode("overwrite").parquet("/path/to/output/event_counts")

# Stop Spark session when done (optional for interactive environments)
spark.stop()
