from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, sum as spark_sum, count, when

# Initialize Spark session with default configuration (adjust paths if needed)
spark = SparkSession.builder \
    .appName("EventVolumeAndToneSummary") \
    .getOrCreate()

# Define the input table name based on typical schema patterns. 
# If a specific topic or source is provided in metadata, replace 'events' here.
input_table_name = "events" 

# Read data from Parquet (assuming events are stored as parquet files)
# Adjust file path if your environment specifies a different location for Kafka/Cassandra exports.
df_events = spark.read.parquet(f"/data/{input_table_name}")

# Ensure required columns exist: action_country, tone_type, violent_event_flag
required_columns = ["action_country", "tone_type", "violent_event_flag"]
missing_cols = [col for col in required_columns if col not in df_events.columns]
if missing_cols:
    raise ValueError(f"Missing required columns: {missing_cols}")

# Calculate metrics grouped by action_country
summary_df = (df_events
              .groupBy("action_country")
              .agg(
                  # Event volume: count of records per country
                  spark_sum(col("*")).alias("event_volume"), 
                  
                  # Violent-event count: sum where violent_event_flag is true/1
                  when(col("violent_event_flag").isin([True, 1]), col("action_country")) \
                   .count().alias("violent_event_count"),
                   
                  # Average tone: mean of numeric values in 'tone_type' column (assuming it's a float/int)
                  avg(col("tone_type")).alias("average_tone")
              )
             )

# Persist the summary to Parquet format with overwrite mode for idempotency
summary_df.write.mode("overwrite").parquet(f"/data/{input_table_name}_summary")

spark.stop()
