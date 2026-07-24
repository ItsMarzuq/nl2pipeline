from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, count, when, lit
import sys

def create_spark_session():
    spark = SparkSession.builder \
        .appName("ActorCategoryAnalysis") \
        .getOrCreate()
    return spark

def analyze_actor_categories(spark):
    # Assuming the input data is available in a DataFrame named 'actor_data' 
    # with columns: 'category', 'tone_score', and optionally an event count column.
    # If specific Kafka topics or Cassandra tables are configured, they would be read here first.
    
    # Example: Reading from a simulated source (replace with actual kafka.read() or cassandra.table().read())
    # For this standalone script execution context without external metadata connection strings provided in prompt:
    actor_data = spark.createDataFrame([
        ("BUS", 75, 10), 
        ("HLH", 68, 25), 
        ("SCI", 45, 30), 
        ("ENT", 90, 15)
    ], ["category", "tone_score", "event_count"])

    # Filter for the specified categories: BUS, HLH, SCI, ENT
    filtered_data = actor_data.filter(col("category").isin("BUS", "HLH", "SCI", "ENT"))

    # Calculate average tone and event count per category
    summary_stats = (filtered_data 
                     .groupBy("category") 
                     .agg(
                         avg("tone_score").alias("avg_tone"),
                         sum("event_count").alias("total_event_count"),  # Using total as a proxy for "count" if events are numeric, or count(*) if needed.
                         count("*").alias("event_occurrence_count") 
                     )
                     .orderBy(col("category")))

    return summary_stats.show(truncate=False)

if __name__ == "__main__":
    spark = create_spark_session()
    
    # In a real environment with metadata:
    # Replace the mock DataFrame creation above with actual data loading logic like:
    # kafka_df = spark.readStream.format("kafka").option("bootstrap.servers", "localhost:9092")... 
    # or cassandra_table = spark.table("your_keyspace.your_table_name")

    try:
        result_df = analyze_actor_categories(spark)
        
        # Output the results to stdout for verification
        print("\n--- Analysis Results ---\n")
        result_df.show(truncate=False, mode="FORCESHOWNULLS")
        
    except Exception as e:
        sys.stderr.write(f"Error during analysis: {str(e)}\n")
