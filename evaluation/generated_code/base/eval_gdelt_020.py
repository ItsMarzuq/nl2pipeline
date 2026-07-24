from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, count, when, to_date, month_name, desc
import json

def create_spark_session():
    spark = SparkSession.builder \
        .appName("WeeklyToneTracker") \
        .getOrCreate()
    return spark

def load_events(spark):
    """Load events from Kafka topic 'science_health_events'"""
    # Assuming the data is available as a DataFrame with columns: 
    # event_id, category (e.g., science/health), date, tone_score
    
    try:
        kafka_topic = "science_health_events"
        
        # Read raw JSON or Avro from Kafka using Spark Structured Streaming or Batch
        # For this example, we assume a batch read for simplicity. 
        # In production, use spark.readStream if real-time tracking is needed.
        
        df_raw = spark.read \
            .option("header", "true") \
            .json(
                f"kafka://{kafka_topic}/science_health_events/raw_data.jsonl"
            )

    except Exception as e:
        # Fallback to CSV if JSON fails or for testing purposes with sample data structure
        df_raw = spark.read.csv("file:///data/science_health_events/events.csv", header=True, inferSchema=True)
    
    return df_raw

def enrich_with_metadata(spark):
    """Enrich events with metadata from Cassandra keyspace 'event_metrics'"""
    # Assuming a table exists in Cassandra: event_metrics (id, category, date_range_start, tone_avg_weekly)
    # We simulate this by creating a temporary DataFrame or reading directly if available
    
    try:
        cassandra_keyspace = "event_metrics"
        
        # Read from Kafka topic 'cassandra_sync' which holds the latest Cassandra data
        df_cassandra = spark.read \
            .option("header", "true") \
            .json(
                f"kafka://{cassandra_keyspace}/sync_data.jsonl"
            )

    except Exception:
        # Fallback for testing with sample schema if Kafka read fails
        df_cassandra = spark.createDataFrame([
            ("evt_001", "science", 2023, 4.5),
            ("evt_002", "health", 2023, 3.8)
        ], ["id", "category", "year", "tone_avg_weekly"])

    return df_cassandra

def calculate_weekly_tone(spark):
    """Calculate weekly average tone for science and health events"""
    
    # Load raw event data from Kafka topic 'science_health_events'
    df_raw = load_events(spark)
    
    # Enrich with metadata if available (optional step, assuming we have historical averages)
    try:
        df_cassandra = enrich_with_metadata(spark)
        
        # Join events with Cassandra metrics for additional context or validation
        df_enriched = df_raw.join(df_cassandra.alias("c"), "event_id", how="left")
    except Exception as e:
        print(f"Warning: Could not join Cassandra data. Proceeding without enrichment.")
        df_enriched = df_raw

    # Ensure date column is parsed correctly (assuming ISO format YYYY-MM-DD)
    from pyspark.sql.functions import to_date
    
    if "date" in df_enriched.columns:
        df_enriched = df_enriched.withColumn("parsed_date", to_date(col("date"), "yyyy-MM-dd"))
    
    # Filter for science and health categories only
    filtered_df = df_enriched.filter((col(df_enriched["category"]) == "science") | (col(df_enriched["category"]) == "health"))

    if filtered_df.count() == 0:
        print("No events found matching 'science' or 'health'.")
        return None
    
    # Group by week and calculate average tone score per category
    weekly_tone = filtered_df.groupBy(
        col(df_enriched["parsed_date"]).floor("week").alias("date_week"), 
        col("category")
    ).agg(
        avg(col("tone_score")).alias("avg_tone_score"),
        count("*").alias("event_count")
    )

    # Sort by date and category for readability
    weekly_tone = weekly_tone.orderBy(desc("date_week"), desc("category"))

    return weekly_tone

def save_to_kafka(spark, df_output):
    """Write the result back to Kafka topic 'weekly_tone_report'"""
    
    try:
        kafka_topic_out = "science_health_events/weekly_tone_report"
        
        # Write as JSON lines for structured streaming or batch output
        spark.write \
            .format("json") \
            .option("mode", "nonstrict") \
            .save(f"kafka://{kafka_topic_out}/output.jsonl")

    except Exception:
        print("Warning: Could not write to Kafka. Saving locally instead.")
        
        # Fallback: Save to local file for inspection or Cassandra if configured
        df_output.write.mode("overwrite").json("/tmp/weekly_tone_report/")

def main():
    spark = create_spark_session()
    
    try:
        weekly_data = calculate_weekly_tone(spark)
        
        if weekly_data is not None and weekly_data.count() > 0:
            save_to_kafka(spark, weekly_data)
            
            # Display results for verification
            print("Weekly Average Tone Report:")
            weekly_data.show(truncate=False)

    except Exception as e:
        print(f"Error during pipeline execution: {e}")
    
    spark.stop()

if __name__ == "__main__":
    main()
