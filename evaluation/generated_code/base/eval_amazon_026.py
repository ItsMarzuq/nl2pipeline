from pyspark.sql import SparkSession
import re

def trim_and_standardize_titles(df: "DataFrame") -> "DataFrame":
    """
    Trims leading and trailing whitespace from 'product_title' 
    and standardizes the title text to consistent casing (lowercase).
    
    Args:
        df (pyspark.sql.DataFrame): Input DataFrame containing a column named 'product_title'.
        
    Returns:
        pyspark.sql.DataFrame: Output DataFrame with cleaned product titles.
    """
    # Trim whitespace and convert to lowercase using SQL expressions for efficiency
    clean_df = df.withColumn(
        "cleaned_product_title", 
        lower(trim(col("product_title")))
    )
    
    return clean_df

# Initialize Spark session (ensure this matches your environment setup)
spark = SparkSession.builder \
    .appName("ProductTitleCleaner") \
    .getOrCreate()

# Example usage: Replace 'raw_data' with the actual DataFrame from Kafka or Cassandra ingestion
# raw_data = spark.read.format("kafka").option("subscribe", "products_raw").load() 
# # Or if reading directly from a table in Cassandra via JDBC/Spark SQL connector
# raw_data = spark.sql("SELECT * FROM products_table")

if __name__ == "__main__":
    # Assuming 'raw_data' is available as per your ingestion pipeline context
    cleaned_df = trim_and_standardize_titles(raw_data)
    
    # Optional: Save the result to a new table or write out for verification
    # Example: Write back to Cassandra (adjust keyspace and table name accordingly)
    # clean_table_name = "products_cleaned"
    # cleaned_df.write.mode("overwrite").saveAsTable(clean_table_name)

    # Or save as Parquet/CSV for inspection
    # cleaned_df.coalesce(1).write.parquet("/tmp/product_titles_cleaned")
