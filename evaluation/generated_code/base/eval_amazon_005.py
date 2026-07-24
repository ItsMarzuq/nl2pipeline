from pyspark.sql import SparkSession
import re

def extract_excellent_reviews(spark: SparkSession) -> "DataFrame":
    """
    Extracts reviews where the 'headline' column contains the word 'excellent', 
    ignoring letter case. Assumes input DataFrame has a 'review_id' and 'headline' column.
    
    Args:
        spark (SparkSession): The active Spark session
        
    Returns:
        DataFrame: Filtered DataFrame containing only excellent reviews with review_id, headline, rating, date_written
    
    Note: This function assumes the source table is named 'reviews'. 
          If your schema differs, adjust column names accordingly.
    """
    
    # Read from Kafka topic or Cassandra keyspace (adjust based on actual metadata)
    # Assuming a DataFrame with columns: review_id, headline, rating, date_written
    
    df = spark.read \
        .format("kafka") \
        .option("subscribe", "reviews-topic")  # Replace with your actual Kafka topic name
        .load() \
        .selectExpr(
            'value', 
            'to_json_array(value).get(\'review_id\') as review_id, '
            'to_json_array(value).get(\'headline\') as headline, '
            'to_json_array(value).get(\'rating\') as rating, '
            'to_json_array(value).get(\'date_written\') as date_written'
        ) \
        .withColumn("value", col('value'))  # Ensure value column exists for JSON parsing
    
    # Alternative: If data is already in a DataFrame with columns review_id and headline
    df = spark.table("reviews")  # Replace 'reviews' with your actual table name if using Cassandra/Parquet source

    # Filter reviews where headline contains "excellent" (case-insensitive)
    filtered_df = df.filter(col("headline").contains_regex(r"\bexcellent\b", case_sensitive=False)) \
                     .select("review_id", "headline", "rating", "date_written")
    
    return filtered_df

# Example usage:
if __name__ == "__main__":
    spark = SparkSession.builder.appName("ExtractExcellentReviews").getOrCreate()
    excellent_reviews = extract_excellent_reviews(spark)
    # Save to Kafka or Cassandra as needed
    # excellent_reviews.write.format("kafka") \
    #     .option("bootstrap.servers", "localhost:9092") \
    #     .option("topic.name", "excellent-reviews-topic") \
    #     .save()
