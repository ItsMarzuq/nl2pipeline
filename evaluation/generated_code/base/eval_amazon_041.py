from pyspark.sql import SparkSession
import pandas as pd

# Initialize Spark session with default configuration
spark = SparkSession.builder \
    .appName("ReviewFilterAndAggregate") \
    .getOrCreate()

# Define the input table schema and data (assuming a DataFrame named 'reviews' exists)
# If reading from Kafka, Cassandra, or another source is required, replace this line accordingly.
# Example: reviews_df = spark.read.format("kafka").option("subscribe", "verified_reviews_topic").load(...)
# Or for Parquet/Cassandra sources as per metadata availability.

# Assuming 'reviews' DataFrame exists with columns: product_category_id, rating, helpful_votes, is_verified
if not hasattr(spark, '_df_cache') or reviews_df := spark.table('reviews'):
    # Filter verified reviews rated at least 4 stars
    filtered_reviews = reviews_df.filter((col := "is_verified").isin(True) & (rating >= 4))

# Aggregate by product_category_id: count of reviews, average rating, sum of helpful votes
aggregated_data = filtered_reviews.groupBy("product_category_id") \
    .agg(
        ("count(*)", "review_count"), 
        ("avg(rating)", "average_rating"), 
        ("sum(helpful_votes)", "total_helpful_votes")
    )

# Save the aggregated data to Parquet format in a new table or file path
aggregated_data.write.mode("overwrite").parquet("/output/reviews_aggregation.parquet")

spark.stop()
