from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, count, when

# Initialize Spark session with default configuration
spark = SparkSession.builder \
    .appName("ReviewAggregationPipeline") \
    .getOrCreate()

# Define the input table name and schema based on typical review data structure.
# Adjust 'review_table' to match your actual Kafka topic or Cassandra source if different.
input_table_name = "review_data"  # Replace with actual table/topic name from metadata

# Read data from the specified source (adjusting for Parquet, CSV, JSON, etc.)
# Assuming input is available as a DataFrame in Spark SQL context.
df_reviews = spark.read \
    .option("header", True) \
    .csv("/path/to/reviews/input.csv")  # Replace with actual data path or Kafka/Cassandra reader

# Ensure required columns exist: product_category, star_rating (or similar rating column), review_id
# If using a DataFrame API directly from metadata sources like Cassandra/Parquet/Kafka:
df_reviews = spark.read \
    .format("parquet") \
    .option("path", "/path/to/reviews/input.parquet") \
    .load()

# Check if the schema matches expected columns (product_category, star_rating)
required_columns = ["product_category", "star_rating"]
missing_cols = [col for col in required_columns if col not in df_reviews.columns]
if missing_cols:
    raise ValueError(f"Missing required columns: {', '.join(missing_cols)}")

# Aggregate review count and average star rating by product category
df_aggregated = df_reviews \
    .groupBy("product_category") \
    .agg(
        count("*").alias("review_count"),
        avg(col("star_rating")).alias("average_star_rating")
    ) \
    .orderBy(col("product_category"))

# Save the aggregated data as Parquet partitioned by product_category
df_aggregated.write.mode("overwrite") \
    .partitionBy("product_category") \
    .parquet("/path/to/output/aggregated_reviews.parquet")  # Replace with actual output path

spark.stop()
