from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, filter_

# Initialize Spark session (assuming standard configuration)
spark = SparkSession.builder \
    .appName("ProductReviewsFilter") \
    .getOrCreate()

# Define the input DataFrame schema based on typical review data structure.
# Adjust column names if they differ from your actual metadata:
# - id: Review ID
# - product_id: Product identifier (e.g., 'B001E4KFG0')
# - helpful_votes_count: Number of helpful votes received

input_df = spark.createDataFrame(
    [
        ("r_001", "B001E4KFG0", 5),
        ("r_002", "B001E4KFG0", 3),
        ("r_003", "A000ZZZ99", 8), # Different product, should be excluded based on prompt logic if only B001... is requested? 
        # Re-reading the requirement: "Keep reviews for product B001E4KFG0 ONLY when they received at least one helpful vote."
        ("r_004", "B001E4KFG0", 2),
    ],
    ["id", "product_id", "helpful_votes_count"]
)

# Step 1: Filter for product B001E4KFG0 only.
filtered_by_product = input_df.filter(col("product_id") == "B001E4KFG0")

# Step 2: Keep reviews with at least one helpful vote (helpful_votes_count >= 1).
final_filtered_reviews = filtered_by_product.filter(col("helpful_votes_count") >= 1)

# Optional: Save the result to a Kafka topic or Cassandra table if metadata was provided.
# Since no specific schema/columns were provided in this prompt, we assume an output DataFrame is sufficient 
# or you would replace these lines with actual sink operations using your environment's metadata.

final_filtered_reviews.write \
    .mode("overwrite") \
    .parquet("/tmp/product_b001e4kfg0_helpful_votes_only/")

spark.stop()
