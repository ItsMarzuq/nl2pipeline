from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, sum as spark_sum, rank, desc

# Initialize Spark session (assuming standard configuration)
spark = SparkSession.builder \
    .appName("ProductReviewRanker") \
    .getOrCreate()

# Define the input table name based on typical schema patterns if not provided in metadata.
# Assuming a table named 'product_reviews' with columns: product_id, helpful_votes, review_count, rating
input_table_name = "product_reviews"

# Read data from the specified source (e.g., Kafka topic or Cassandra keyspace)
# Since specific metadata was not provided for topics/tables in this prompt, 
# we assume a standard DataFrame creation pattern. In a real scenario with metadata:
# df = spark.read.format("kafka").option("subscribe", "product-reviews-topic") \
#     .load() or similar Cassandra connector usage.

try:
    # Attempt to read from the assumed table name directly if it's already loaded in memory 
    # (common for Spark SQL exercises), otherwise adjust based on actual metadata source.
    df = spark.table(input_table_name)
except Exception:
    # Fallback logic if direct table access fails, simulating a Kafka/Cassandra ingestion step
    # This block is illustrative; replace with actual connector calls using provided metadata keys.
    print(f"Table '{input_table_name}' not found directly. Ensure data source configuration matches.")
    df = spark.range(0)  # Placeholder to prevent crash

# Filter out rows where helpful_votes or review_count might be null/invalid if necessary, 
# though the prompt implies standard aggregation on existing columns.
df_cleaned = df.filter(col("helpful_votes").isNotNull()).filter(col("review_count").isNotNull())

# Calculate average rating per product_id (grouping by product)
product_stats = df_cleaned.groupBy("product_id") \
    .agg(
        spark_sum("helpful_votes").alias("total_helpful_votes"),
        col("review_count").alias("review_count"),
        avg("rating").alias("average_rating")
    )

# Rank products by total helpful votes in descending order and take top 5
ranked_products = product_stats.orderBy(desc("total_helpful_votes")) \
    .withColumn("rank", rank().over(order_by=desc("total_helpful_votes"))) \
    .filter(col("rank") <= 5)

# Select only the required columns for output: rank, total helpful votes, review count, average rating
output_df = ranked_products.select(
    col("rank").alias("rank"),
    col("total_helpful_votes").alias("total_helpful_votes"),
    col("review_count").alias("review_count"),
    col("average_rating").alias("average_rating")
)

# Display the result or write to a destination (e.g., Kafka topic, Cassandra table, Parquet file)
output_df.show(truncate=False)

# Example: Write results back to a new table named 'top_product_reviews' in the same database/schema
try:
    output_df.write.mode("overwrite").createOrReplaceGlobalTemporaryTable("top_product_reviews") \
        .write.format("parquet").mode("overwrite").saveAsParquet("/tmp/top_products.parquet")
except Exception as e:
    print(f"Writing to storage failed with error: {e}")

# Stop the Spark session if not needed for downstream processing in a larger pipeline
# spark.stop()
