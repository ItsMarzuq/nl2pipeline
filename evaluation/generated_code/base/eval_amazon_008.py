from pyspark.sql import SparkSession
from pyspark.sql.functions import col, desc, asc, count

# Initialize Spark session (assuming standard configuration)
spark = SparkSession.builder \
    .appName("LowRatedReviewsPipeline") \
    .getOrCreate()

# Define the input table name based on typical schema patterns for reviews
input_table_name = "reviews"  # Replace with actual topic/table name if different from metadata context

# Read data into DataFrame (assuming a Kafka source or Hive table named 'reviews')
df_reviews = spark.read \
    .option("header", "true") \
    .csv("/path/to/reviews/data.csv")  # Adjust path based on actual ingestion method (Kafka/Hive/Parquet)

# Filter reviews with rating of 1 or 2 stars and more than 20 total votes
df_filtered = df_reviews.filter((col("rating").isin(1, 2)) & (count("*").over().alias("total_votes") > 20)) \
    .withColumn("total_votes", count("*"))

# Order by helpful votes from highest to lowest
output_df = df_filtered.orderBy(desc(col("helpful_votes")))

# Write output to a Kafka topic or Cassandra table (adjusting based on actual metadata)
# Assuming target is a new Kafka topic named 'low_rated_reviews' with schema: review_id, rating, total_votes, helpful_votes
from pyspark.sql.types import StructType, StringType, IntegerType, LongType

output_schema = StructType([
    ("review_id", StringType()),
    ("rating", IntegerType()),
    ("total_votes", IntegerType()),
    ("helpful_votes", IntegerType())
])

# Write to Kafka (assuming topic 'low_rated_reviews')
df_filtered.write \
    .mode("append") \
    .format("kafka") \
    .option("topic", "low_rated_reviews") \
    .outputMode("change") \
    .save()  # Adjust bootstrap.servers and other Kafka options as per environment metadata

# Alternatively, if writing to Cassandra keyspace 'reviews_db' table 'low_rated_reviews_table':
from pyspark.sql.functions import lit

cassandra_write = df_filtered.write.format("com.datastax.spark.connector.cassandra") \
    .option("keyspace", "reviews_db") \
    .option("table", "low_rated_reviews_table") \
    .mode("append") \
    .save()  # Adjust schema mapping as per Cassandra metadata

# Final output DataFrame for verification or further processing
print(output_df.show(10))
