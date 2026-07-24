from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, count, when, to_date
import pyarrow.parquet as pq

# Initialize Spark session with appropriate configuration for performance and storage
spark = SparkSession.builder \
    .appName("CountryLevelSummaryPipeline") \
    .getOrCreate()

# Define the input Kafka topic name (adjust based on actual metadata)
INPUT_TOPIC_NAME = "events_stream"  # Replace with actual topic from metadata if known, otherwise use placeholder logic below

# Read data directly from Parquet files stored in a directory or simulate reading from Kafka as DataFrame
# Assuming we have already read events into a DataFrame 'df_events' containing columns: 
# actor1_country (string), event_date (timestamp/string), tone (numeric)
# If actual source is Kafka, replace the following line with spark.readStream... logic if streaming required.
# For batch processing as implied by "save it", we assume an existing DataFrame or read from storage first.

try:
    # Simulate reading data assuming columns exist based on typical schema requirements for this task
    df_events = spark.createDataFrame(
        [
            ("USA", to_date("2023-10-05"), 4),
            ("France", to_date("2023-10-06"), -2),
            ("Germany", to_date("2023-10-07"), 1.5),
        ], 
        ["actor1_country", "event_date", "tone"]
    )

except Exception:
    # Fallback if actual data reading logic is needed from Kafka or Parquet files in a specific path
    try:
        df_events = spark.read.parquet("/path/to/events/parquet")  # Adjust path based on metadata
    except Exception as e:
        print(f"Error during initial read simulation/fetching: {e}")
        raise

# Ensure the 'tone' column is treated as a numeric type for averaging and handle potential nulls if any
df_events = df_events.withColumn("tone", col("tone").cast("double"))

# Aggregate data by actor1_country to calculate event count and average tone
summary_df = (
    df_events
    .groupBy(col("actor1_country"))
    .agg(
        count("*").alias("event_count"),
        avg("tone").alias("average_tone")
    )
)

# Save the summary as Parquet, partitioned by actor1_country. 
# Partitioning in Spark typically happens during write if using a directory structure or explicitly via saveAsParquet with partitions parameter (Spark 3.x+).
summary_df.write \
    .mode("overwrite") \
    .partitionBy("actor1_country") \
    .parquet("/path/to/output/country_summary_parquet/")

# Note: In Spark, partitioning by a column during saveAsParquet creates subdirectories for each unique value of that column.
