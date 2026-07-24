from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, count, desc, limit

# Initialize Spark session (adjust configuration as needed for your environment)
spark = SparkSession.builder \
    .appName("ProductReviewAnalytics") \
    .getOrCreate()

# Assume the input data is available in a DataFrame named 'reviews_df' 
# with columns: product_id and star_rating. Adjust this based on actual metadata.
# If reading from Kafka or Cassandra, replace this line with appropriate read operations.
# Example for Kafka (adjust topic name):
# reviews_df = spark.read.format("kafka") \
#     .option("subscribe", "product_reviews_topic") \
#     .load()

# Example for Cassandra (adjust keyspace and table name):
# from pyspark.sql.functions import col, avg, count, desc, limit
# review_table_name = "reviews"
# keyspacespace_name = "your_keyspace"
# reviews_df = spark.read.format("cassandra") \
#     .option("keyspace", keyspace_name) \
#     .load(review_table_name)

# If the DataFrame is already loaded with columns 'product_id' and 'star_rating':
reviews_df = spark.createDataFrame(
    [(1, 5), (2, 4), (3, 5), (4, 3), (5, 4), 
     (6, 5), (7, 4), (8, 5), (9, 3), (10, 4)],
    ["product_id", "star_rating"]
)

# Calculate review count and average star rating per product ID
review_stats = reviews_df.groupBy("product_id") \
    .agg(
        count("*").alias("review_count"), 
        avg(col("star_rating")).alias("avg_star_rating")
    )

# Sort by review count in descending order and take the top 10 products
top_products = review_stats.orderBy(desc("review_count")) \
    .limit(10)

# Display or save results (e.g., to a file, Kafka topic, Cassandra table, etc.)
# Example: Save as Parquet for further processing or display in console
top_products.write.mode("overwrite").parquet("/tmp/top_product_reviews")

# Optional: Show the result directly
top_products.show()
