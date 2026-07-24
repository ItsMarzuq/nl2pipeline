from pyspark.sql import SparkSession
from pyspark.sql.functions import col, trim, lower, regexp_extract, lit, when, countDistinct
import re

# Initialize Spark session with default configuration
spark = SparkSession.builder \
    .appName("ReviewDataCleaningPipeline") \
    .getOrCreate()

def clean_review_dataset(input_path: str) -> None:
    """
    Cleans the review dataset by trimming text columns, validating star ratings, 
    checking vote counts, and removing duplicate review IDs.
    
    Args:
        input_path (str): Path to the CSV file containing raw review data.
                          Expected columns: id, user_id, product_id, rating, votes_count, title, body
    
    Steps performed:
    1. Load data from CSV with inferred schema or specified column names.
    2. Trim whitespace from text fields (title and body).
    3. Validate star ratings are numeric values between 0 and 5.
    4. Ensure vote counts are non-negative integers.
    5. Remove duplicate review IDs based on the 'id' column, keeping only one instance per ID.
    
    Output:
        Cleaned DataFrame written to a new CSV file or returned for further processing.
    """

    # Read raw data from input path (assuming standard columns)
    df = spark.read.csv(input_path, header=False, inferSchema=True) \
               .withColumnRenamed("col1", "id") \
               .withColumnRenamed("col2", "user_id") \
               .withColumnRenamed("col3", "product_id") \
               .withColumnRenamed("col4", "rating") \
               .withColumnRenamed("col5", "votes_count") \
               .withColumnRenamed("col6", "title") \
               .withColumnRenamed("col7", "body")

    # Trim whitespace from text columns (title and body)
    df = df.withColumn("title", trim(col("title"))) \
           .withColumn("body", trim(col("body")))

    # Convert rating to float for validation, handling non-numeric values by dropping them
    try:
        df_rating_float = col("rating").cast(float)
    except Exception:
        print("Warning: Some ratings could not be converted to float. Dropping invalid rows.")
        df_rating_float = None

    # Validate star rating is between 0 and 5 (inclusive), drop if out of range or non-numeric
    valid_ratings = when(df_rating_float.isNotNull() & (df_rating_float >= 0) & (df_rating_float <= 5), 
                      lit(1)) \
                  .otherwise(lit(None)).alias("rating_validated")

    # Ensure votes_count is a non-negative integer, drop if negative or invalid type
    try:
        df_votes_int = col("votes_count").cast(int)
    except Exception:
        print("Warning: Some vote counts could not be converted to int. Dropping invalid rows.")
        df_votes_int = None

    valid_votes = when(df_votes_int.isNotNull() & (df_votes_int >= 0), 
                     lit(1)) \
                .otherwise(lit(None)).alias("votes_validated")

    # Combine validation results and drop rows where either rating or votes are invalid
    df_cleaned = df.withColumn("rating_check", valid_ratings) \
                   .withColumn("votes_check", valid_votes) \
                   .filter(col("rating_check").isin(1)) \
                   .drop("rating_check") \
                   .filter(col("votes_check").isin(1)) \
                   .drop("votes_check")

    # Remove duplicate review IDs, keeping the first occurrence of each ID
    df_unique = df_cleaned.dropDuplicates(["id"])

    # Write cleaned data to output path (CSV format)
    output_path = input_path.replace(".csv", "_cleaned.csv") if ".csv" in input_path else "output/cleaned_reviews.csv"
    
    from pyspark.sql import functions as F
    
    df_unique.write \
        .mode("overwrite") \
        .option("header", "true") \
        .option("delimiter", ",") \
        .save(output_path)

if __name__ == "__main__":
    # Example usage: replace with actual input path
    clean_review_dataset("/path/to/input/reviews.csv")
