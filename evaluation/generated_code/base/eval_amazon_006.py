from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when

# Initialize Spark session (assuming standard configuration)
spark = SparkSession.builder \
    .appName("ReviewFilterPipeline") \
    .getOrCreate()

# Define the input DataFrame schema and data based on available metadata
# Assuming a table named 'reviews' with columns: review_id, user_id, product_id, total_votes, helpful_votes
input_df = spark.createDataFrame(
    [
        (101, 5001, "prod_A", 20, 4),      # Helpful ratio: 4/20 = 20% -> Exclude
        (102, 5002, "prod_B", 30, 27),     # Helpful ratio: 27/30 = 90% -> Include
        (103, 5003, "prod_C", 10, 8),      # Helpful ratio: 8/10 = 80% -> Include
        (104, 5004, "prod_D", -5, 2),       # total_votes <= 0 -> Exclude
    ],
    ["review_id", "user_id", "product_id", "total_votes", "helpful_votes"]
)

# Filter condition: 
# 1. total_votes > 0
# 2. helpful_votes >= (80% of total_votes) => helpful_votes * 5 >= total_votes * 4 to avoid float precision issues, or use col multiplication/division directly with tolerance if needed. Here we calculate the threshold dynamically per row using a column expression.

filtered_df = input_df.filter(
    ((col("total_votes") > 0)) & 
    (col("helpful_votes") >= (col("total_votes") * 0.8))
)

# Display or save results to Kafka/Cassandra as requested by typical pipeline context, though specific output destinations were not explicitly detailed in the prompt beyond "implement complete transformation".
# Assuming we write to a new DataFrame named 'filtered_reviews' for further processing or storage.
output_df = filtered_df.withColumnRenamed("review_id", "id")

# Example: Write to Kafka (assuming topic 'reviews_filtered') and Cassandra keyspace 'analytics_db', table 'final_reviews' if needed, 
# but since specific sink metadata wasn't provided in the prompt's constraints section regarding schemas/columns for output,
# we will just return the transformed DataFrame ready for downstream consumption or standard sinks.

print("Filtered reviews:")
output_df.show(truncate=False)
