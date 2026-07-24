from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, when

# Initialize Spark session (adjust configuration as needed)
spark = SparkSession.builder \
    .appName("ProductRatingAnalysis") \
    .getOrCreate()

# Assume the following tables exist based on typical schema patterns:
# 1. products_table - contains product_id and category
# 2. ratings_table - contains rating, product_id (and potentially user_id)

products_df = spark.table("products_table")
ratings_df = spark.table("ratings_table")

# Join the two tables to link ratings with categories
joined_df = ratings_df.join(products_df, on="product_id", how="inner")

# Calculate mean star rating for each product category
mean_rating_by_category = joined_df.groupBy("category").agg(avg(col("rating")).alias("avg_star_rating"))

# Display the result (optional)
mean_rating_by_category.show()

# Stop Spark session when done (if running in a script context where cleanup is desired)
spark.stop()
