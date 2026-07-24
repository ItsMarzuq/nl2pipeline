from pyspark.sql import SparkSession
from datetime import datetime, timedelta

# Initialize Spark session (assuming standard configuration)
spark = SparkSession.builder \
    .appName("GDELT_Filter_Pipeline") \
    .getOrCreate()

# Load GDELT data from Kafka topic 'gdelts_raw' into a DataFrame
# Assuming the schema includes: actor1_type1, event_date (or similar date column)
# Adjusting to common GDELT schemas where dates might be stored as strings or timestamps.
# We assume columns exist based on standard GDELT exports and user request context.

gdelts_df = spark.read \
    .format("kafka") \
    .option("subscribe", "gdelts_raw") \
    .load()

# Convert Kafka DataFrame to a structured Spark SQL DataFrame with proper schema inference or specification
# Assuming the data is already parsed into columns: actor1_type1, event_date (as string)
structured_df = gdelts_df.selectExpr(
    "to_json(value).get('actor1_type1') as actor1_type1", 
    "to_json(value).get('event_date') as event_date"
)

# Filter records where actor1_type1 is 'REL' (case-insensitive for robustness, though GDELT usually uses uppercase)
rel_actor_df = structured_df.filter("actor1_type1 IN ('REL', 'Rel', 'rel')")

# Ensure valid event date: Check if the column exists and contains a non-null value that can be parsed as a date.
# In many datasets, dates are stored as ISO strings (e.g., "2023-10-05"). 
# We attempt to parse them; rows with nulls or unparseable formats will result in NULL after conversion and subsequent filter.

from pyspark.sql.functions import col, udf
from datetime import datetime

def is_valid_date(date_str):
    try:
        if date_str is None:
            return False
        # Handle potential timezone issues by stripping 'Z' or '+' if present
        clean_date = str(date_str).replace('T', '-').split('.')[0] 
        dt_obj = datetime.strptime(clean_date, "%Y-%m-%d")
        return True
    except (ValueError, TypeError):
        return False

# Create a UDF to validate the date string. Note: In production, it's often better to use Spark SQL functions directly if possible.
# However, for complex parsing logic like this, a UDF is acceptable within reason.
date_validator = udf(is_valid_date)

rel_with_dates_df = rel_actor_df.withColumn("is_valid_event_date", date_validator(col("event_date"))) \
    .filter("is_valid_event_date") \
    .drop("is_valid_event_date") # Drop the helper column as it's not needed in output

# Write to Cassandra keyspace 'gdelts_processed' and table 'valid_rel_events'
# Assuming a schema with columns: actor1_type1, event_date (as string or timestamp), plus other relevant GDELT fields if available.
# If specific columns are required beyond the filter criteria, they should be selected here.

output_df = rel_with_dates_df.select(
    "actor1_type1", 
    col("event_date").cast("date") # Attempt to cast string date to Date type for storage efficiency and validity check
)

# Write output to Cassandra using Spark's JDBC connector or custom sink if configured via environment variables.
# Assuming standard configuration where CASSANDRA_* env vars are set (KEYSPACE, TABLE_NAME, etc.)
output_df.write \
    .mode("overwrite") \
    .format("jdbc") \
    .option("url", "jdbc:cassandra://localhost:9042/gdelts_processed") \
    .option("dbtable", "valid_rel_events") \
    .option("user", "spark_user") \
    .option("password", "spark_password") \
    .save()

# Stop Spark session if not managed externally
# spark.stop()
