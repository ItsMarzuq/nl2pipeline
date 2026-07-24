from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, when, lit

# Initialize Spark session with default configuration
spark = SparkSession.builder \
    .appName("ReviewVerificationAnalysis") \
    .getOrCreate()

# Define the schema for input data (adjust based on actual metadata if provided)
# Assuming columns: product_category_id, review_status (verified/unverified), and other potential fields
input_schema = "product_category_id INT, review_status STRING"

# Read raw data from Kafka topic 'reviews_raw' into a DataFrame
raw_df = spark.read \
    .format("kafka") \
    .option("subscribe", "reviews_raw") \
    .load()

# Parse the value column to extract JSON or delimited text (adjust based on actual format)
# Assuming values are JSON strings containing product_category_id and review_status
parsed_df = raw_df.selectExpr(
    "CAST(value AS STRING)", 
    "parse_json(CAST(value AS STRING)).get('product_category_id', 0).asLong() as product_category_id",
    "parse_json(CAST(value AS STRING)).get('review_status', 'unknown').cast(StringType()) as review_status"
)

# Filter out rows where review_status is not verified or unverified (optional, but recommended for data quality)
filtered_df = parsed_df.filter(col("review_status").isin("verified", "unverified"))

# Group by product_category_id and count the number of reviews per status
category_counts = filtered_df.groupBy(
    col("product_category_id"), 
    col("review_status")
).agg(count("*").alias("count_per_status"))

# Pivot the data to get verified and unverified counts in separate columns for each category
pivoted_df = category_counts.pivot("review_status", ["verified", "unverified"]).agg(
    sum(col("count_per_status")).alias("total_count")
)

# Rename pivot column names if necessary (Spark defaults might vary slightly depending on version/settings)
final_result = pivoted_df.withColumnRenamed("count_per_verified", "verified_reviews").withColumnRenamed("count_per_unverified", "unverified_reviews")

# Display the result to verify correctness
final_result.show(truncate=False)

# Stop Spark session when done (optional, depending on environment requirements)
spark.stop()
