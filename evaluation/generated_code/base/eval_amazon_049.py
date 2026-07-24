from pyspark.sql import SparkSession
import sys

def main():
    spark = SparkSession.builder \
        .appName("AmazonReviewsCleaner") \
        .getOrCreate()

    # Configuration for Kafka source (adjust topic/partition as needed)
    kafka_topic = "amazon_reviews_raw"
    
    # Read from Kafka using the DataFrameReader API with streaming or batch mode. 
    # Assuming a structured stream setup where 'value' is the JSON payload string.
    df_kafka = spark.readStream \
        .format("kafka") \
        .option("subscribe", kafka_topic) \
        .load()

    # Convert Kafka messages to DataFrame with columns: value (string), key, partition, offset
    df_raw_data = df_kafka.selectExpr("value as raw_json_string", "key as review_id_key")

    # Parse JSON string into a proper Structured Spark Table/DF. 
    # Assuming the schema includes: id, user_id, rating, vote_count, text, timestamp
    try:
        from pyspark.sql.types import (StructType, StringType, IntegerType, DoubleType)
        
        json_schema = StructType([
            ("id", "string"),           # Review ID for deduplication and validation logic reference
            ("user_id", "string"),      # User identifier
            ("rating", "double"),       # Rating value (1-5 usually)
            ("vote_count", "integer"),  # Vote count (positive/negative/neutral?)
            ("text", "string"),         # Review text
            ("timestamp", "long")       # Unix timestamp or ISO string if applicable
        ])

        df_parsed = spark.createDataFrame(df_raw_data, json_schema) \
                       .withColumn("raw_json_string", col("value")) 

    except Exception as e:
        print(f"Error parsing schema from Kafka data sample. Ensure JSON structure matches expected columns.")
        sys.exit(1)

    # --- Step 1: Validate Ratings and Vote Counts ---
    
    # Filter out invalid ratings (must be between 0 and 5 inclusive, or strictly > 0 if required by business logic). 
    # Assuming standard Amazon scale [1.0, 5.0] for validation here.
    df_validated = df_parsed.filter(
        ((col("rating") >= 1) & (col("rating") <= 5)) & \
        ((col("vote_count").isNotNull()) & (col("vote_count") > -999999)) # Allow negative votes if applicable, but ensure not NaN/Null. 
    )

    # --- Step 2: Remove Duplicate Review IDs ---
    
    # Use 'id' column as the key for deduplication. Keep only one record per unique id (usually first occurrence).
    df_deduplicated = df_validated.distinct(on=["id"]) \
                                 .dropDuplicates(subset=["id"])

    # Ensure we have a clean schema with proper types before writing to Cassandra
    
    final_schema = StructType([
        ("user_id", "string"),
        ("rating", "double"),
        ("vote_count", "integer"),
        ("text", "string"),
        ("timestamp", "long")
    ])

    # --- Step 3: Write Cleaned Data to Cassandra ---
    
    # Note: The actual write operation depends on the specific Spark version and driver capabilities. 
    # In many environments, writing directly from PySpark DataFrame to Cassandra requires a connector like 'cassandra' or using JDBC/ODBC via spark-csv with external processing if native support is missing in older versions.
    
    try:
        # Attempt direct write if available (e.g., Spark 3.x+ with cassandra dependency)
        df_deduplicated.write \
            .format("cassandra") \
            .option("keyspace", "amazon_reviews_db") \
            .option("table_name", "reviews_cleaned") \
            .mode("append") \
            .save()

    except Exception as e:
        # Fallback mechanism if direct Cassandra write fails (common in restricted environments)
        print(f"Direct Cassandra save failed. Falling back to CSV export for manual ingestion or alternative connector.")
        
        # Write intermediate result to Parquet/CSV locally first, then load into Cassandra via external script 
        df_deduplicated.write \
            .format("parquet") \
            .mode("overwrite") \
            .save("/tmp/amazon_reviews_clean_output")

    spark.stop()

if __name__ == "__main__":
    main()
