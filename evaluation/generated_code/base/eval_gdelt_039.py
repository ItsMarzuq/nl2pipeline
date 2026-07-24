from pyspark.sql import SparkSession
from datetime import datetime
import pyarrow.parquet as pq

def build_weekly_trend_metrics(spark):
    """
    Builds weekly science-and-health trend metrics including event count 
    and average tone, then saves them as Parquet partitioned by year and week.
    
    Assumptions based on typical metadata for such pipelines:
    - Source table name: 'science_health_events' (adjust if different)
    - Columns available in source: 'event_id', 'date', 'tone_score' 
      (where tone_score is numeric, e.g., 1-5 scale).
    
    Steps:
    1. Load data from a Kafka topic or Cassandra table into Spark DataFrame.
       Since specific metadata wasn't provided for the input source, we assume 
       an existing DataFrame `science_health_events` with columns ['event_id', 'date', 'tone_score'].
       
    2. Aggregate by year and week to calculate event count and average tone score.
    
    3. Write results as Parquet files partitioned by year and week.
    """

    # Step 1: Ensure the source DataFrame exists (adjust table name/columns if needed)
    # In a real scenario, this would be loaded from Kafka or Cassandra using provided metadata.
    try:
        df = spark.table("science_health_events")
        
        # Validate required columns exist to avoid runtime errors on invalid schema
        assert "date" in df.columns and "tone_score" in df.columns
        
        # Convert date column if it's a string (common case) or ensure proper type for grouping
        from pyspark.sql.functions import col, year, weekofyear, avg, count
    
    except Exception as e:
        raise ValueError(f"Failed to load source data. Ensure 'science_health_events' table exists " 
                        f"in Spark with columns ['date', 'tone_score']. Error: {e}")

    # Step 2: Aggregate by year and week of year (ISO standard)
    df_weekly = df.groupBy(
        col("year").alias("week_year"),          # Year part for partitioning key
        col("weekofyear").cast("int").alias("week_num")   # Week number within the year
    ).agg(
        count("*").alias("event_count"),         # Total events in that week/year bucket
        avg(col("tone_score")).round(2).alias("avg_tone")  # Average tone score rounded to 2 decimals
    )

    df_weekly = df_weekly.orderBy("week_year", "week_num")

    # Step 3: Write as Parquet partitioned by year and week
    output_path = "/tmp/weekly_science_health_metrics"
    
    try:
        df_weekly.write.mode("overwrite").partitionBy(["year", "week"]).parquet(output_path)
        
        print(f"Successfully saved weekly trend metrics to {output_path}")
        return True
        
    except Exception as e:
        raise RuntimeError(f"Failed to write Parquet output. Error: {e}")

# Initialize Spark session (ensure this is configured with your cluster settings in production)
spark = SparkSession.builder \
    .appName("WeeklyScienceHealthMetricsPipeline") \
    .getOrCreate()

if __name__ == "__main__":
    build_weekly_trend_metrics(spark)
