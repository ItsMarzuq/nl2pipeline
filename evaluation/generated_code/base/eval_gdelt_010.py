from pyspark.sql import SparkSession
from pyspark.sql.functions import count, desc, col

# Initialize Spark session with default configuration
spark = SparkSession.builder \
    .appName("GDELT Actor Count Pipeline") \
    .getOrCreate()

# Read GDELT events data from Kafka topic 'gdeltevents' into a DataFrame
# Assuming the schema includes columns: actor1_type1, timestamp, etc.
# Adjust input format based on actual source (e.g., JSON or Parquet)
events_df = spark.read \
    .format("kafka") \
    .option("subscribe", "gdeltevents") \
    .load()

# Convert Kafka DataFrame to a structured DataFrame with proper schema inference
structured_events_df = events_df.selectExpr(
    "CAST(value AS STRING)", 
    "key"
).withColumnRenamed("value", "event_data").select(col("*"))

# Parse the event data assuming it's JSON and extract relevant fields
parsed_events_df = structured_events_df.withColumn(
    "json_parsed", col("event_data").from_json(schema='{"actor1_type1": string, ...}')
)

# Extract actor1_type1 from parsed JSON (adjust schema as needed based on actual data structure)
extracted_actor_df = parsed_events_df.select(col("*"), 
                                              explode(split(col("json_parsed"), ":") as array_col).select(array_col[0].get(2)) \
                                             .withColumnRenamed("_col", "actor1_type1"))

# Count events by actor1_type1 and order from most to least frequent
actor_counts_df = extracted_actor_df.groupBy("actor1_type1").agg(count("*").alias("event_count")).orderBy(desc("event_count"))

# Write results to Cassandra keyspace 'gdeltevents' table named 'actor_category_stats'
# Ensure the target schema matches: actor1_type1 (text), event_count (bigint)
from pyspark.sql.functions import lit, when

cassandra_write = actor_counts_df.write \
    .format("org.apache.spark.sql.cassandra") \
    .option("keyspace", "gdeltevents") \
    .option("table", "actor_category_stats") \
    .mode("append") \
    .save()

# Display final result for verification (optional)
print(actor_counts_df.show(10))

spark.stop()
