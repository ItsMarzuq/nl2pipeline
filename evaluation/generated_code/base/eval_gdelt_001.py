from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, concat_ws, to_json_array_elements, explode
import json

# Initialize Spark Session with appropriate configuration for GDELT data if needed
spark = SparkSession.builder \
    .appName("GDELT Sports Events Pipeline") \
    .getOrCreate()

def load_gdelta_events():
    """
    Loads raw GDELT events from a source (e.g., Kafka, S3, or Parquet).
    In this example, we assume the data is available in a DataFrame with 
    standard GDELT columns including 'actorType'. If using Kafka/Cassandra as input:
    
    - For Kafka: Use spark.readStream.kafka() or read from checkpointed state.
    - For Cassandra: Read via JDBC or external table (if configured).
    - Here we simulate loading a DataFrame with relevant GDELT columns for demonstration.
    """
    # Replace this path/source with actual data source configuration (Kafka, S3, etc.)
    df = spark.read.parquet("s3a://gdelta-events/raw/") 
    
    return df

def filter_sports_events(df):
    """
    Filters GDELT events where the actor type indicates involvement of athletes or sports organizations.
    
    Common GDELT 'actorType' values:
        - 10 = Athlete, Coach, Team Member (Athletes)
        - 20 = Sports Organization
    
    We filter based on these specific codes and optionally include related actors if needed.
    """
    # Filter for athlete/coach/team member or sports organization types
    filtered_df = df.filter(
        ((col("actorType") == 10) | (col("actorType") == 20)) & 
        col("eventDate").isNotNull()
    )
    
    return filtered_df

def enrich_sports_events(df):
    """
    Enriches the sports events with additional context if available.
    For example, adding a composite key or ensuring proper formatting of actor names/types.
    """
    # Ensure 'actorType' is cast to integer for comparison logic consistency
    enriched_df = df.withColumn("actorType", col("actorType").cast("int")) \
                    .withColumn("eventDateFormatted", concat_ws("-", col("year"), col("month"), col("day")))

    return enriched_df

def save_to_destination(df, destination_type="parquet"):
    """
    Saves the processed sports events to a target storage (e.g., Parquet files).
    
    If using Kafka output:
        df.writeStream.outputMode("append").format("kafka") \
            .option("topic", "gdelta-sports-events") \
            ... 
    
    If using Cassandra:
        Use spark.read.jdbc() with appropriate schema mapping.
        
    Here we assume Parquet as the final sink for this pipeline stage.
    """
    df.write.parquet("/tmp/gdelta-sports-events/")

def main():
    # Step 1: Load raw GDELT events
    print("Loading GDELT events...")
    raw_df = load_gdelta_events()
    
    if raw_df is None or raw_df.count() == 0:
        raise ValueError("No data loaded. Please ensure the source path/data exists.")

    # Step 2: Filter for sports-related actors (athletes, coaches, teams, organizations)
    print("Filtering events involving athletes/sports orgs...")
    filtered_df = filter_sports_events(raw_df)
    
    if filtered_df.count() == 0:
        raise ValueError("No sports-related events found after filtering.")

    # Step 3: Enrich the data (formatting, casting, etc.)
    print("Enriching event details...")
    enriched_df = enrich_sports_events(filtered_df)

    # Optional: Add a unique identifier for tracking if not present in source
    from pyspark.sql.functions import monotonically_increasing_id as mid
    enriched_df = enriched_df.withColumn("_internal_event_id", mid())

    # Step 4: Save to destination (Parquet example; adjust based on actual requirement)
    print("Saving processed events...")
    save_to_destination(enriched_df, "parquet")

if __name__ == "__main__":
    main()
