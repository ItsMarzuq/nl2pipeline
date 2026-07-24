from pyspark.sql import SparkSession
import json

# Initialize Spark session (assuming standard configuration)
spark = SparkSession.builder \
    .appName("ReviewFilterPipeline") \
    .getOrCreate()

# Define the input Kafka topic and output Parquet path based on metadata context
INPUT_TOPIC = "reviews"  # Replace with actual topic name from environment if known, otherwise placeholder
OUTPUT_PATH = "/parquet/reviews_filtered"

# Read data from Kafka (assuming schema inference or explicit registration)
# Note: In a real environment, ensure the DataFrame has columns matching the user's metadata.
try:
    reviews_df = spark.read \
        .format("kafka") \
        .option("startOffset", "0") \
        .load(INPUT_TOPIC)

    # Extract value from Kafka record and convert to string for processing
    review_data = reviews_df.selectExpr("CAST(value AS STRING)")

    # Parse JSON (assuming incoming data is JSON with keys: product_id, headline, rating, helpful_votes)
    parsed_reviews = review_data.withColumn(
        "json_value", json.loads(review_data["value"])
    )

    # Select and rename columns to match requirements: product_id, headline, rating, vote_count (helpful votes)
    filtered_df = parsed_reviews.selectExpr("product_id as productID", 
                                            "headline", 
                                            "rating", 
                                            "helpful_votes") \
        .filter(col("vote_count").isNotNull())

    # Filter reviews with more than 50 helpful votes (> 50, not >=)
    final_df = filtered_df.filter(col("vote_count") > 50).select(
        col("productID"), 
        col("headline"), 
        col("rating"), 
        col("vote_count").alias("votes")
    )

    # Write to Parquet format
    final_df.write.mode("overwrite").parquet(OUTPUT_PATH)

except Exception as e:
    print(f"Error during pipeline execution: {e}")
