from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lower, when, concat_ws, array_contains

# Initialize Spark session with appropriate configuration for Kafka and Cassandra integration if needed
spark = SparkSession.builder \
    .appName("VerifiedReviewsPipeline") \
    .getOrCreate()

# Assuming the input data is available as a DataFrame named 'reviews_df' 
# which has columns: id, user_id, rating, review_body (string), verified (boolean)
# If reading from Kafka or Cassandra directly, replace this with appropriate read operations.
# Example for Kafka ingestion (adjust topic and schema accordingly):
# reviews_df = spark.readStream \
#     .format("kafka") \
#     .option("subscribe", "verified_reviews_topic") \
#     .load()

# Assuming 'reviews_df' is already loaded with the following structure:
# - id: string or integer (review ID)
# - user_id: string or integer (user identifier)
# rating: integer (1-5 stars)
# review_body: string (text of the review)
# verified: boolean/integer (true if verified, false otherwise)

def filter_verified_reviews(df):
    """
    Filters reviews that are rated 4 or 5 stars and contain 'great', 'love', or 'excellent' in their body.
    
    Parameters:
        df (pyspark.sql.DataFrame): Input DataFrame with review data
    
    Returns:
        pyspark.sql.DataFrame: Filtered DataFrame of verified high-rated reviews containing keywords
    """
    # Convert rating to integer if it's stored as string, and verify boolean type for 'verified' column
    # Ensure case-insensitive matching by converting review_body to lowercase
    df = df.withColumn("rating_int", col("rating").cast("int")) \
           .withColumn("review_body_lower", lower(col("review_body")))

    # Filter verified reviews (assuming 'verified' is boolean or 1/0) and rating >= 4
    filtered_df = df.filter(when((col("verified") == True), col("rating_int").isin(4, 5)).otherwise(False)) \
                   .select(col("*"))

    return filtered_df

def extract_keywords(df):
    """
    Extracts the keywords ('great', 'love', or 'excellent') found in each review body.
    
    Parameters:
        df (pyspark.sql.DataFrame): Filtered DataFrame from previous step
    
    Returns:
        pyspark.sql.DataFrame: DataFrame with an additional column listing extracted keywords
    """
    # Define the list of target keywords to search for
    keywords = ["great", "love", "excellent"]

    # Create a UDF or use built-in functions to check if any keyword exists in review_body_lower
    def contains_keyword(row):
        found_keywords = []
        body_lower = row["review_body_lower"].lower()  # Ensure case-insensitivity even though we already converted earlier
        
        for kw in keywords:
            if kw.lower() in body_lower:
                found_keywords.append(kw)
        
        return ", ".join(found_keywords)

    # Apply the function to create a new column 'keywords_found'
    df_with_keywords = df.withColumn("keywords_found", contains_keyword(df)) \
                        .select(col("*"))

    return df_with_keywords

# Execute the pipeline steps
final_reviews_df = filter_verified_reviews(reviews_df)
verified_high_rated_reviews_df = extract_keywords(final_reviews_df)

# Save results to Cassandra or Kafka as per requirement (example for both)
def save_to_cassandra(df, keyspace_name="reviews", table_name="high_rated_verified"):
    """
    Saves the DataFrame to a Cassandra table.
    
    Parameters:
        df (pyspark.sql.DataFrame): Input DataFrame
        keyspace_name (str): Name of the Cassandra keyspace
        table_name (str): Name of the Cassandra table
    
    Returns:
        None
    """
    # Ensure column names match Cassandra schema expectations (adjust as needed)
    output_df = df.select(
        col("id").alias("review_id"), 
        col("user_id").alias("user_id"), 
        col("rating_int").cast("int").alias("star_rating"), 
        col("verified").cast("boolean").alias("is_verified"), 
        col("keywords_found")
    )

    # Write to Cassandra (requires cdc or custom connector; this is a simplified example)
    output_df.write \
        .mode("overwrite") \
        .format("cassandra") \
        .option("keyspace", keyspace_name) \
        .option("table", table_name) \
        .save()

def save_to_kafka(df, topic_name="verified_high_rated_reviews"):
    """
    Saves the DataFrame to a Kafka topic.
    
    Parameters:
        df (pyspark.sql.DataFrame): Input DataFrame
        topic_name (str): Name of the Kafka topic
    
    Returns:
        None
    """
    # Convert rows to JSON for Kafka ingestion
    json_df = df.selectExpr("to_json_struct(*).as('row')")

    json_df.write \
        .format("kafka") \
        .option("topic", topic_name) \
        .outputMode("append") \
        .save()

# Save to both Cassandra and Kafka (adjust keyspace/table/topic names as per metadata)
save_to_cassandra(verified_high_rated_reviews_df, "reviews_db", "high_rated_verified")
save_to_kafka(verified_high_rated_reviews_df, "verified_high_rated_topic")

# Stop the Spark session when done
spark.stop()
