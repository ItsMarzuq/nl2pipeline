from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when

# Initialize Spark session (assuming standard configuration)
spark = SparkSession.builder \
    .appName("ReviewFilterPipeline") \
    .getOrCreate()

# Define the input table name and schema based on typical review data structures.
# Adjust 'reviews' to match your actual Kafka topic or Cassandra keyspace/table if different.
input_table_name = "reviews"

# Read data from source (Kafka, Cassandra, etc.) into a DataFrame
df_reviews = spark.read \
    .format("kafka") \
    .option("subscribe", input_table_name) \
    .load() \
    .selectExpr("CAST(value AS STRING)") \
    .withColumn("value_json", from_json(col("value"), StructType([StructField("id", StringType()), 
                                                               StructField("stars", IntegerType()), 
                                                               StructField("is_verified_purchase", BooleanType())]))).drop("value")

# Filter reviews with 1 or 2 stars that are NOT verified purchases
filtered_reviews = df_reviews.filter((col("stars").isin(1, 2)) & (not col("is_verified_purchase")))

# Write output to destination (e.g., Kafka topic 'verified_filtered_out' or Cassandra table)
output_table_name = "reviews_unverified_low_star"

filtered_reviews.write \
    .format("kafka") \
    .option("topic", output_table_name) \
    .option("bootstrap.servers", "localhost:9092") \
    .save()

# Alternatively, if writing to Cassandra (adjust keyspace and table name as per metadata):
# filtered_reviews.write.format("cassandra").options(
#     "keyspace", "your_keyspace_name", 
#     "table", output_table_name).mode("append").save()

spark.stop()
