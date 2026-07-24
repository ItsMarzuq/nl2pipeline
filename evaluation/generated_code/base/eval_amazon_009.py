from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, count

# Initialize Spark session (assuming standard configuration)
spark = SparkSession.builder \
    .appName("ReviewFilterPipeline") \
    .getOrCreate()

# Define the input table name and schema based on typical review data structure.
# Adjust 'reviews' to match your actual Kafka topic or Cassandra keyspace.table if different.
input_table_name = "reviews"

# Read data from source (e.g., Kafka stream converted to DataFrame, or direct SQL)
# Assuming we are reading a table named 'reviews'. 
# If this is a streaming pipeline starting with Kafka, the code below assumes a DataFrame `df` exists.
# For demonstration of the transformation logic on an existing DataFrame:

def filter_reviews(df):
    """
    Filters reviews based on:
    1. Non-empty product titles (product_title IS NOT NULL AND length > 0)
    2. Valid star ratings between 1 and 5 inclusive
    3. helpful_votes <= total_votes
    
    Args:
        df (pyspark.sql.DataFrame): Input DataFrame with columns like 'review_id', 
                                   'product_title', 'star_rating', 'helpful_votes', 'total_votes'.
    
    Returns:
        pyspark.sql.DataFrame: Filtered DataFrame meeting the criteria.
    """
    # Condition 1: Non-empty product titles
    non_empty_titles = col("product_title").isNotNull() & (col("product_title") != "")

    # Condition 2: Valid star ratings from 1 to 5
    valid_ratings = (col("star_rating") >= 1) & (col("star_rating") <= 5)

    # Condition 3: helpful_votes not exceeding total_votes
    vote_condition = col("helpful_votes").isNotNull() & \
                     col("total_votes").isNotNull() & \
                     (col("helpful_votes") <= col("total_votes"))

    # Combine all conditions using AND logic
    filtered_df = df.filter(non_empty_titles & valid_ratings & vote_condition)

    return filtered_df

# Example usage assuming 'df' is the DataFrame loaded from Kafka or Cassandra table 'reviews'
if __name__ == "__main__":
    try:
        # Replace this with actual data loading logic if not already done in upstream pipeline
        # df = spark.read.format("kafka") \
        #       .option("bootstrap.servers", "localhost:9092") \
        #       .load(...) 
        # OR from Cassandra using Spark JDBC or Databricks SQL connector
        
        # Placeholder for the input DataFrame 'df' containing review data
        df = spark.table(input_table_name)

        filtered_reviews_df = filter_reviews(df)

        # Optional: Write output to another Kafka topic, Hive table, or Delta Lake
        # Example write logic (adjust destination as per your pipeline architecture):
        
        # If writing back to a new Kafka topic 'filtered_reviews':
        # from pyspark.sql.functions import countDistinct
        
        filtered_reviews_df.write \
            .format("kafka") \
            .option("topic", "filtered_reviews_output") \
            .option("checkpointLocation", "/tmp/checkpoint_filtered_reviews") \
            .save()

    except Exception as e:
        # Handle potential errors gracefully in production code
        print(f"Error processing reviews: {e}")
