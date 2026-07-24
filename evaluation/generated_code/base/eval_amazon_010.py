from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, when

# Initialize Spark session with default configuration
spark = SparkSession.builder \
    .appName("AmazonReviewCategoryCount") \
    .getOrCreate()

# Define the schema for Amazon reviews data based on typical structure if not provided in metadata
# Assuming columns: review_id, product_category, user_rating, review_text, created_at
amazon_reviews_df = spark.createDataFrame(
    [
        ("1", "Electronics", 5.0, "Great quality!", "2023-01-01"),
        ("2", "Books", 4.0, "Very informative.", "2023-01-02"),
        ("3", "Clothing", 3.0, "Average fit.", "2023-01-03"),
    ],
    ["review_id", "product_category", "user_rating", "review_text", "created_at"]
)

# Ensure product_category is treated as a string type for grouping
amazon_reviews_df = amazon_reviews_df.withColumn("product_category", col("product_category").cast("string"))

# Compute the number of reviews per category using count() and groupBy()
category_review_counts = (
    amazon_reviews_df.groupBy("product_category")
                     .agg(count("*").alias("review_count"))
)

# Display the results to verify correctness
category_review_counts.show(truncate=False)

# Stop Spark session after completion
spark.stop()
