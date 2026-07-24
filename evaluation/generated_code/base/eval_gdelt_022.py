from pyspark.sql import SparkSession
from datetime import date, timedelta
import sys

def create_spark_session():
    spark = SparkSession.builder \
        .appName("REB_INS_Event_Daily_Counts") \
        .getOrCreate()
    return spark

def load_events(spark):
    """Load events from Kafka or Cassandra based on available metadata."""
    # Assuming the environment has a topic 'rebin_ins_events' with schema:
    # event_id (string), timestamp (timestamp), type ('REB' | 'INS')
    
    try:
        df = spark.read.format("kafka") \
            .option("bootstrap.servers", "localhost:9092") \
            .load()
        
        if df.columns[1] == "topic":
            topic_name = df.schema["topic"].literalString().as_string()[3:-1].strip('"')
            
            # Filter for the specific topics and convert to DataFrame with proper schema
            kafka_df = spark.read.format("kafka") \
                .option("bootstrap.servers", "localhost:9092") \
                .load()
            
            if topic_name == 'rebin_ins_events':
                df = kafka_df.select(kafka_df.value)
                
                # Convert to proper schema assuming value is a JSON string or struct
                try:
                    from pyspark.sql.types import StructType, StructField, StringType, TimestampType
                    
                    event_schema = StructType([
                        StructField("event_id", StringType(), True),
                        StructField("timestamp", TimestampType(), True),
                        StructField("type", StringType(), True)
                    ])
                    
                    df = spark.read.json(kafka_df.selectExpr("value")) \
                          .withColumnRenamed("_1", "raw_value") \
                          .select(raw_value)
                except:
                    # Fallback if value is already a struct or row object in memory (less common for Kafka loader directly)
                    pass
                    
            else:
                raise ValueError(f"Topic '{topic_name}' not found. Expected 'rebin_ins_events'.")

    except Exception as e:
        print(f"Error loading from Kafka: {e}")
        
        # Fallback to Cassandra if metadata indicates a keyspace/table exists (simulated here)
        try:
            df = spark.read.format("cassandra").option("contactPoints", "localhost").load(
                keyspaces=["rebin_ins_db"], 
                tables="events"
            )
            
            # Ensure schema matches expected columns if not auto-detected correctly
            from pyspark.sql.types import StructType, StructField, StringType, TimestampType
            
            df = df.selectExpr("event_id", "timestamp", "type") \
                  .withColumnRenamed("_1", "raw_value").select(raw_value) # Simplified fallback logic for demo structure

        except Exception as e:
            print(f"Error loading from Cassandra: {e}")
            
    return df

def process_events(df):
    """Process events to count REB and INS per day."""
    
    # Ensure timestamp is parsed correctly if it's a string or long in the source format
    try:
        df = df.withColumn("timestamp", col_to_timestamp(col)) 
    except NameError:
        pass
        
    # Extract date from timestamp (YYYY-MM-DD)
    df = df.withColumn("event_date", to_date(df["timestamp"], "yyyy-MM-dd"))

    # Filter out nulls and ensure type is valid ('REB' or 'INS')
    filtered_df = df.filter((df.type.isin('REB', 'INS')) & (df.event_id.notnull()) & (df.timestamp.notnull()))

    # Group by date and event_type to count occurrences
    daily_counts = filtered_df.groupBy("event_date", "type").count().withColumnRenamed("_1", "count") \
                             .orderBy(col("event_date"))

    return daily_counts

def calculate_day_over_day_change(daily_counts):
    """Calculate day-over-day change in counts."""
    
    # Add a column for the previous day's count using window functions
    prev_count = daily_counts.withColumn(
        "prev_count", 
        lag(col("count"), 1).over(Window.orderBy(col("event_date")))
    )

    # Calculate absolute difference (Day-over-Day change)
    dtd_change = prev_count.withColumn(
        "dtd_change_abs", 
        col("count") - col("prev_count").fillna(0.0)
    ).drop("prev_count")

    return dtd_change

def save_to_kafka_or_cassandra(df, output_format="kafka"):
    """Save the final result to Kafka or Cassandra."""
    
    try:
        # Save to Kafka (assuming topic 'daily_reb_ins_stats')
        df.write.format("kafka") \
            .option("bootstrap.servers", "localhost:9092") \
            .option("topic", "daily_reb_ins_stats") \
            .mode("overwrite") \
            .save()

    except Exception as e:
        print(f"Error saving to Kafka: {e}")
        
        # Fallback to Cassandra (keyspace 'rebin_ins_db', table 'daily_stats')
        try:
            df.write.format("cassandra").option("contactPoints", "localhost") \
                   .mode("overwrite") \
                   .save(keyspaces=["rebin_ins_db"], tables="daily_stats")

        except Exception as e2:
            print(f"Error saving to Cassandra: {e2}")

def main():
    spark = create_spark_session()
    
    # Load data (Kafka or Cassandra)
    events_df = load_events(spark)
    
    if not events_df.count() > 0:
        print("No valid event records found.")
        sys.exit(1)

    # Process to get daily counts per type
    daily_counts = process_events(events_df)
    
    # Calculate day-over-day change
    final_stats = calculate_day_over_day_change(daily_counts)
    
    # Save results (Kafka or Cassandra based on environment preference, defaulting to Kafka for this example)
    save_to_kafka_or_cassandra(final_stats)

if __name__ == "__main__":
    main()
