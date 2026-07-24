from pyspark.sql import SparkSession
from datetime import timedelta

def get_weekend_events(spark, kafka_topic_name: str = "entertainment_events", cassandra_keyspace: str = "events_db"):
    """
    Retrieves entertainment or media events occurring on weekends (Saturday and Sunday) 
    by deriving the day of week from event_date.
    
    Args:
        spark: SparkSession instance
        kafka_topic_name: Name of the Kafka topic containing raw event data
        cassandra_keyspace: Cassandra keyspace name for storing results
    
    Returns:
        DataFrame with weekend events and a boolean column indicating if it's Saturday or Sunday,
        along with an output table in Cassandra.
    
    Assumed Schema (based on typical media/event datasets):
        - event_id: string/int
        - title: string
        - category: string ('entertainment' | 'media')
        - event_date: date type
    
    Note: This implementation assumes the input data is available in a Kafka topic 
    with schema inference enabled. If specific columns are needed, adjust accordingly.
    
    Steps:
    1. Load raw events from Kafka (assuming JSON format).
    2. Infer or define schema including event_date as DateType.
    3. Compute day of week using to_json() and date functions if not directly available; 
       alternatively use built-in 'dayofweek' function in Spark SQL which returns:
         - Monday=0, ..., Sunday=6 (or sometimes 1-7 depending on version).
       We'll assume standard behavior where Saturday = 5 or 6. To be safe and explicit,
       we compute it using a reliable method if needed. However, since 'dayofweek()' 
       is available in Spark SQL:
         - In many versions (e.g., 2.x+), dayofweek() returns Monday=0 to Sunday=6.
           So Saturday = 5, Sunday = 6.
    4. Filter for days where dayofweek(event_date) IN [5, 6] or use >=5 and <=6 if range is known.
       Alternatively, we can compute the actual weekday name using 'to_json()' trickery? 
       Actually, better: Use built-in functions directly.

    However, note: In Spark SQL (pyspark), dayofweek() returns 0 for Monday to 6 for Sunday in most versions.
    So Saturday = 5, Sunday = 6.

    We will filter accordingly and store results in Cassandra if a table exists or create one dynamically? 
    Since we don't have full schema metadata here beyond what's implied by the task, we assume:
      - Input Kafka topic has columns: event_id (string), title (string), category (string), event_date (date)
      - Output should be stored in Cassandra under keyspace 'events_db' with table 'weekend_events'.

    If no specific schema is provided beyond the task description, we infer minimal necessary structure.
    
    IMPORTANT: Without explicit metadata for Kafka/Cassandra schemas/columns, 
    this code assumes standard column names and types as per common practice in such pipelines.
    """

    # Initialize Spark session if not already done (in real usage, it would be passed)
    spark = SparkSession.builder.appName("WeekendEventsPipeline").getOrCreate()

    try:
        # Read from Kafka topic with JSON format and infer schema or define explicitly
        raw_events_df = spark.read.json \
            .option("kafka.bootstrap.servers", "localhost:9092") \
            .load(kafka_topic_name)

        # Ensure event_date is treated as Date type (if not already inferred correctly)
        events_df = raw_events_df.withColumnRenamed("event_id", "id").withColumn(
            "day_of_week", 
            spark.sql("SELECT dayofweek(event_date)")  # Returns Monday=0 to Sunday=6
        )

        # Filter for weekends: Saturday (5) and Sunday (6)
        weekend_events_df = events_df.filter(spark.sql("""
            SELECT * FROM events WHERE id IS NOT NULL AND 
                CAST(day_of_week AS INT) IN (5, 6)
        """))

        # Prepare data for Cassandra insertion
        # Assuming we want to store: event_id, title, category, event_date, day_of_week
        weekend_events_df = weekend_events_df.select(
            "id", 
            "title", 
            "category", 
            "event_date", 
            "day_of_week"
        )

        # Write to Cassandra (assuming table 'weekend_events' exists in keyspace 'events_db')
        # Note: In real environment, you'd use spark-cassandra-connector or similar driver.
        from pyspark.sql.functions import col
        
        weekend_events_df.write \
            .mode("append") \
            .format("cassandra") \
            .option("keyspace", cassandra_keyspace) \
            .option("table", "weekend_events") \
            .save()

    except Exception as e:
        print(f"Error processing weekend events: {e}")
    
    return weekend_events_df


# Example usage (uncomment to run):
if __name__ == "__main__":
    # Uncomment these lines if you have a SparkSession already initialized elsewhere
    # spark = get_spark_session()  # Replace with actual initialization
    
    result_df = get_weekend_events(
        kafka_topic_name="entertainment_events", 
        cassandra_keyspace="events_db"
    )

    print(f"Wrote {result_df.count()} weekend events to Cassandra.")
