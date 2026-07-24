from pyspark.sql import SparkSession
from datetime import datetime

# Initialize Spark session (adjust configuration based on your environment)
spark = SparkSession.builder \
    .appName("ReviewDateParsingPipeline") \
    .getOrCreate()

# Assume the input DataFrame is named 'reviews' and contains a column 'review_date' of type string or timestamp.
# If it's already a date/timestamp, this step ensures standardization to Python datetime objects for validation logic 
# (though Spark handles native types well). We proceed assuming 'review_date' exists in the schema.

def parse_and_filter_reviews(df):
    """
    Parses the review_date column and discards rows with invalid dates.
    
    Args:
        df (pyspark.sql.DataFrame): Input DataFrame containing a 'review_date' column.
        
    Returns:
        pyspark.sql.DataFrame: Filtered DataFrame where only valid date rows remain.
    """
    # Check if the column exists to avoid runtime errors on schema mismatch
    assert "review_date" in df.columns, "'review_date' column not found in input DataFrame."

    # Attempt conversion using Spark's built-in parsing capabilities or explicit function calls
    # We use 'to_timestamp' with a default format string as a fallback if the data is mixed type/string.
    # If the schema already defines review_date as DateType, we can cast directly; otherwise parse strings.
    
    try:
        # Try to convert using Spark's built-in date parsing which handles various formats automatically 
        # or use explicit format specification if known (e.g., 'yyyy-MM-dd').
        # Assuming a common ISO-like format for robustness unless specified otherwise, we attempt generic conversion first.
        
        parsed_df = df.withColumn(
            "review_date_parsed",
            f.to_timestamp("review_date") 
                .fillna(None)  # Handle nulls gracefully if needed before validation
        )

        # Filter out rows where the parsing failed (result is NULL or invalid timestamp representation in string form)
        valid_df = parsed_df.filter(f.col("review_date_parsed").isNotNull())
        
    except Exception as e:
        raise ValueError(f"Failed to parse review_date column. Error details: {e}")

    # Drop the temporary parsing column if not needed downstream, keeping only original columns + validated date
    final_df = valid_df.drop("review_date_parsed")

    return final_df

# Execute the transformation on your input DataFrame (replace 'reviews' with actual table name)
input_table_name = "reviews"  # Replace this with your actual Kafka topic or Cassandra source table name if using a connector like spark-cassandra-connector
output_table_name = "valid_reviews_filtered_by_date" 

try:
    from pyspark.sql.functions import col
    
    df_input = spark.read \
        .format("jdbc") \
        .option("url", f"jdbc:cassandra://<your_cassandra_host>:9042/<keyspace>") \
        .option("dbtable", input_table_name) \
        .load()  # Adjust connector options based on your environment (e.g., kafka, jdbc, parquet source)

    if df_input is None:
        raise ValueError(f"Failed to load data from {input_table_name}. Check connection and schema.")

    processed_df = parse_and_filter_reviews(df_input)

    # Save the result back to storage or another table
    output_format = "jdbc"  # Or 'parquet', 'csv' depending on your downstream needs
    
    if output_format == "jdbc":
        from pyspark.sql.functions import current_date
        
        processed_df.write \
            .mode("overwrite") \
            .format(output_format) \
            .option("url", f"jdbc:cassandra://<your_cassandra_host>:9042/<keyspace>") \
            .option("dbtable", output_table_name) \
            .save()

    print(f"Pipeline completed successfully. Validated {processed_df.count()} rows.")

except Exception as e:
    spark.stop()
    raise RuntimeError(f"Pipeline execution failed with error: {e}") from e
