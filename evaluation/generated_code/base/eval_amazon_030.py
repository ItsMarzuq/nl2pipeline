from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, distinct

# Initialize Spark session (adjust configuration as needed)
spark = SparkSession.builder \
    .appName("DropDuplicateReviews") \
    .getOrCreate()

# Assume the input DataFrame is named 'reviews' and contains a column 'review_id'.
# If reading from Kafka or Cassandra, replace this line with appropriate read operations.
# Example for Kafka: 
# reviews = spark.read.format("kafka").option("subscribe", "your_topic_name").load().select(col('value')) \
#     .withColumn('raw_value', col('value').cast('string')).withColumn('review_id', split(col('raw_value'), '|')[0])

# Example for Cassandra (assuming a table 'reviews' with keyspace and schema):
# reviews = spark.read.format("cassandra").option("keyspace", "your_keyspace") \
#     .option("table", "reviews").load()

# If the DataFrame is already loaded, use it directly. Here we assume 'reviews' exists in memory or has been read above.

def drop_duplicate_reviews(df):
    """
    Drops duplicate reviews based on review_id and keeps a single record for each unique ID.
    
    Parameters:
        df (pyspark.sql.DataFrame): Input DataFrame with at least a column named 'review_id'.
        
    Returns:
        pyspark.sql.DataFrame: Deduplicated DataFrame containing one row per unique review_id.
    """
    # Use distinct on the specific columns to remove duplicates while preserving all other data for each group
    deduped_df = df.distinct(col('review_id'))
    
    return deduped_df

# Execute the transformation
resulting_reviews = drop_duplicate_reviews(reviews)

# Optionally save or write results (e.g., to Kafka, Cassandra, Parquet, etc.)
# Example: resulting_reviews.write.format("parquet").mode("overwrite").saveAsTable("deduplicated_reviews")
