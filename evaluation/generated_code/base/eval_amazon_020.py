from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, when

# Initialize Spark session (assuming standard configuration)
spark = SparkSession.builder \
    .appName("AverageStarRatingPipeline") \
    .getOrCreate()

# Define the input table name and schema based on typical review data structure.
# Adjust 'reviews' to match your actual Kafka topic or Cassandra keyspace.table if different.
input_table_name = "reviews"

# Read data from source (Kafka, Cassandra, etc.) into a DataFrame
df_reviews = spark.read \
    .format("kafka") \
    .option("subscribe", input_table_name) \
    .load() \
    .selectExpr("CAST(value AS STRING)") \
    .withColumn("value_json", from_json(col("value"), schema=StructType([
        ("review_id", StringType()), 
        ("user_id", StringType()), 
        ("product_id", StringType()), 
        ("rating", IntegerType()), 
        ("body", StringType())
    ])))

# Filter reviews that mention "excellent" in the review body (case-insensitive)
df_filtered = df_reviews.filter(when(col("body").contains("excellent"), True).otherwise(False))

# Calculate average star rating for filtered reviews
average_rating = df_filtered.agg(avg("rating").alias("avg_star_rating"))

# Display result or write to output destination (e.g., Kafka topic, Cassandra table)
result_df = average_rating.select(col("*"))

# Example: Write the result back to a new Kafka topic named "review_stats"
output_table_name = "review_stats"
result_df.write \
    .format("kafka") \
    .option("subscribe", output_table_name) \
    .save()

spark.stop()
