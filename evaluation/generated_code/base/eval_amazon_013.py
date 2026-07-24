from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as spark_sum, count, when

# Initialize Spark session (assuming standard configuration)
spark = SparkSession.builder \
    .appName("VoteAggregationPipeline") \
    .getOrCreate()

# Define input and output topics/tables based on metadata assumptions
# Input: product_votes table with columns [product_id, category_id, helpful_votes, total_votes]
input_table_name = "product_votes"
output_table_name = "category_helpfulness_metrics"

# Read data from Kafka topic or Cassandra keyspace (assuming Hive-style tables for Spark SQL)
# Adjust source based on actual metadata: replace 'hive' with kafka/cassandra if needed
df_input = spark.read \
    .format("jdbc") \
    .option("url", "jdbc:mysql://localhost:3306/your_database_name") \
    .option("dbtable", input_table_name) \
    .load()

# Transform the dataframe to calculate category-level metrics
df_output = df_input.groupBy(
    col("category_id").alias("product_category"), 
    spark_sum(col("helpful_votes")).alias("sum_helpful_votes"), 
    count("*").alias("total_count")  # Represents total votes if each row is a vote, or adjust schema accordingly
).withColumn(
    "ratio",
    when(spark_sum(col("helpful_votes")) > 0, spark_sum(col("helpful_votes")).divide(count("*"))) \
     .otherwise(0.0)
)

# Write output to Kafka topic or Cassandra keyspace (assuming Hive-style tables for Spark SQL)
df_output.write.mode("overwrite") \
    .format("jdbc") \
    .option("url", "jdbc:mysql://localhost:3306/your_database_name") \
    .option("dbtable", output_table_name) \
    .save()

# Stop the Spark session if not needed for long-running pipelines
spark.stop()
