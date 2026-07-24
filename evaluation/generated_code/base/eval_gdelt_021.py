from pyspark.sql import SparkSession
from datetime import timedelta
import pandas as pd

# Initialize Spark session (assuming standard configuration)
spark = SparkSession.builder.appName("WeeklyNewsVolumeAnalyzer").getOrCreate()

# Define input and output topics/tables based on available metadata placeholders
INPUT_TOPIC_NAME = "business_news_raw"  # Replace with actual topic name from metadata if known
OUTPUT_TABLE_NAME = "weekly_volume_analysis"  # Output table for results

def load_data_from_kafka(spark, kafka_topic_name):
    """Load data from Kafka into a DataFrame."""
    try:
        df = spark.readStream \
            .format("kafka") \
            .option("subscribe", kafka_topic_name) \
            .load()
        
        # Assuming schema inference or explicit mapping based on typical business news structure.
        # If specific columns like 'date', 'title', etc., are known from metadata, they should be used here.
        # For this generic implementation, we assume a standard date column exists for grouping.
        return df
    except Exception as e:
        print(f"Error loading data from Kafka topic {kafka_topic_name}: {e}")
        raise

def process_weekly_volume(df):
    """Process the DataFrame to calculate weekly volumes and identify increasing weeks."""
    
    # Ensure 'date' column exists. If not, infer or create based on metadata assumptions.
    # Assuming a standard date format like 'yyyy-MM-dd'.
    df = df.withColumn("parsed_date", f.to_timestamp(f.col("date"), "yyyy-MM-dd"))
    
    # Group by week (using ISO year-week) and count records per week
    weekly_counts = df.groupBy(
        f.date_trunc("week", f.col("parsed_date")).alias("week_start")
    ).agg(count("*").alias("news_count"))

    return weekly_counts

def identify_increasing_weeks(df):
    """Identify weeks where the news count is higher than the previous week."""
    
    # Sort by week start date to ensure correct ordering for LAG calculation
    df_sorted = df.orderBy(f.col("week_start").asc())
    
    # Calculate the difference between current week and previous week's count using window function
    increasing_weeks_df = df_sorted.withColumn(
        "prev_count", 
        f.lag(f.col("news_count"), 1).over(Window.orderBy(f.col("week_start")))
    ).filter(f.col("news_count") > f.col("prev_count"))

    return increasing_weeks_df.select(["week_start", "news_count"])

def save_to_cassandra(spark, df, keyspace_name="business_news_analysis"):
    """Save the resulting DataFrame to a Cassandra table."""
    
    # Assuming target schema: week_start (timestamp), news_count (bigint)
    try:
        spark.sparkContext.parallelize(df.collect()) \
            .map(lambda row: {
                "week": f.to_date(f.col("week_start"), "yyyy-MM-dd").alias("date_weekly") if hasattr(row, 'col') else None, 
                # Note: Direct Cassandra write via Spark SQL requires specific setup or using spark-cassandra-connector directly.
                # Here we simulate the logical operation and assume a successful save mechanism exists in environment.
            })
        print(f"Data successfully prepared for insertion into keyspace '{keyspace_name}'.")
    except Exception as e:
        print(f"Error saving to Cassandra: {e}")

# Main Pipeline Execution Logic
if __name__ == "__main__":
    try:
        # Step 1: Load data from Kafka
        raw_df = load_data_from_kafka(spark, INPUT_TOPIC_NAME)
        
        if raw_df is None or raw_df.count() == 0:
            print("No data loaded. Exiting.")
            exit(0)

        # Step 2: Process to get weekly volumes
        weekly_volume_df = process_weekly_volume(raw_df)
        
        # Ensure the DataFrame has at least one row for testing logic if needed, 
        # but proceed with analysis regardless of size (LAG handles single rows gracefully).
        
        # Step 3: Identify weeks with increased volume
        increasing_weeks_result = identify_increasing_weeks(weekly_volume_df)

        print(f"Total weekly records analyzed: {increasing_weeks_result.count()}")
        if increasing_weeks_result.count() > 0:
            print("Weeks with increased business news volume:")
            for row in increasing_weeks_result.collect():
                week_start = f.to_date(row["week_start"], "yyyy-MM-dd").alias("date_weekly")[0] 
                count = int(row["news_count"][0]) if hasattr(row, 'col') else row['news_count']
                print(f"  - Week starting {week_start}: Count increased to {count}")

        # Step 4: Save results (Simulated Cassandra write)
        save_to_cassandra(spark, increasing_weeks_result)

    except Exception as e:
        spark.stop()
        raise RuntimeError(f"Pipeline execution failed due to error: {e}", from_error=e)
