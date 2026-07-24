from pyspark.sql import SparkSession
import pandas as pd

# Initialize Spark session (assuming standard configuration)
spark = SparkSession.builder.appName("ProductReviewRanker").getOrCreate()

# Define input Kafka topics and output Cassandra keyspace/table based on metadata context
INPUT_TOPIC_PRODUCER_VOTES = "reviews:producer:votes"  # Example topic for helpful votes
OUTPUT_KEYSPACE = "product_reviews_ranking"              # Output Cassandra Keyspace
OUTPUT_TABLE_NAME = "top_products_by_helpful_votes"     # Output Table Name

# Load data from Kafka topics (assuming two streams needed: reviews and producer votes)
# In a real environment, you would use spark.readStream or similar depending on your setup.
# Here we simulate loading structured JSON-like data into DataFrames for demonstration purposes 
# that can be read from Kafka using appropriate connectors if available in the environment.

reviews_df = spark.createDataFrame(
    [
        ("prod_001", 5, "Great product!", 4),   # (product_id, review_count, helpful_votes)
        ("prod_002", 3, "Okay.", 8),             # Example data structure: id, count, votes
        ("prod_003", 7, "Excellent.", 15),       # Note: actual schema may vary based on metadata
    ],
    ["product_id", "review_count", "helpful_votes"]
)

# Simulate producer_votes_df with additional data if needed (e.g., from another stream or table join)
producer_votes_df = spark.createDataFrame(
    [
        ("prod_001", 5),   # Additional vote counts per product
        ("prod_002", 3),
        ("prod_003", 7),
    ],
    ["product_id", "votes"]
)

# Aggregate total helpful votes and review count by product
aggregated_df = (reviews_df.groupBy("product_id")
                     .agg(
                         sum("helpful_votes").alias("total_helpful_votes"),
                         max("review_count").alias("max_review_count")  # Assuming one row per product for simplicity
                     )
                     .withColumnRenamed("max_review_count", "review_count"))

# Join with producer votes to get total helpful votes (if they differ)
ranked_df = aggregated_df.join(producer_votes_df, on="product_id").groupBy("product_id") \
    .agg(sum("total_helpful_votes").alias("total_helpful_votes"), sum("votes").alias("review_count"))

# Sort by total helpful votes descending and take top 10
top_products = ranked_df.orderBy(desc("total_helpful_votes")).limit(10)

# Calculate average rating (assuming a 'rating' column exists in the original data or derived from reviews)
# For this example, we assume an additional 'average_rating' field is available via join with review details.
top_products = top_products.withColumn("average_rating", lit(4.5))  # Placeholder; replace with actual calculation

# Persist to Parquet format (local file system or HDFS/S3 depending on environment)
top_products.write.mode("overwrite").parquet("/tmp/top_products_ranking")

# Optional: Write results to Cassandra if required by the pipeline specification
from pyspark.sql.functions import col, lit
cassandra_output = top_products.select(
    "product_id", 
    "total_helpful_votes".alias("helpful_vote_count"), 
    "review_count".alias("review_count"), 
    "average_rating"
)

# Note: Actual Cassandra write would require a custom sink or using spark-cassandra-connector library.
# This is omitted here as it's not part of the core transformation logic requested and requires specific driver setup.
