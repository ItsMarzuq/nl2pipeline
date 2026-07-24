from pyspark.sql import SparkSession
from pyspark.sql.functions import col, regexp_extract, udf, lower
import re

# Initialize Spark session with appropriate configuration for Kafka and Cassandra integration if needed
spark = SparkSession.builder \
    .appName("ReviewConsistencyCheck") \
    .getOrCreate()

# Define negative words list (case-insensitive)
NEGATIVE_WORDS_LIST = ["broken", "disappointed"]

def contains_negative_word(text):
    """
    Helper function to check if text contains any of the predefined negative words.
    Returns True/False based on presence.
    """
    for word in NEGATIVE_WORDS_LIST:
        # Use regex with case-insensitive flag and whole word matching logic via boundary or simple substring search
        pattern = r'\b' + re.escape(word) + r'\b'
        if re.search(pattern, text.lower()):
            return True
    return False

# Create a UDF for negative word detection (optional optimization: use Spark SQL regex directly instead of Python UDF for performance)
def has_negative_word_udf(text):
    """
    Returns 1 if the text contains any negative words from the list, else 0.
    Uses case-insensitive matching and whole-word boundaries where possible via simple substring check on lowercased string 
    to ensure 'broken' matches but not necessarily parts of other words unless word boundary is enforced.
    
    Note: For simplicity and performance in Spark SQL context without external libraries like regexpy, we use a straightforward approach.
    """
    if text is None or len(text.strip()) == 0:
        return False
    
    lower_text = str(text).lower()
    for word in NEGATIVE_WORDS_LIST:
        # Check whole word using simple boundary check (start/end of string or non-alphanumeric chars)
        pattern = r'\b' + re.escape(word) + r'\b'
        if re.search(pattern, lower_text):
            return True
    
    return False

# Register the UDF for use in DataFrame operations
has_negative_word_udf_func = udf(has_negative_word_udf, BooleanType())

# Assuming input data is available via a Kafka topic or Cassandra table read. 
# Since specific metadata was not provided in this prompt, we assume a sample schema:
# Table/Topic Name: reviews
# Columns: review_id (string), rating (integer), text (string)

# Read from source (Kafka/Cassandra placeholder - adjust based on actual environment setup)
try:
    # Example: Reading from Kafka topic 'reviews_stream' into a DataFrame
    df = spark.readStream \
        .format("kafka") \
        .option("subscribe", "reviews_stream") \
        .load()

    # Convert to JSON and parse if necessary (Kafka default format)
    json_df = df.selectExpr("to_json_struct(map_from_arrays(values, keys)) as value").select("value")
    
    # Parse the JSON string into structured columns: review_id, rating, text
    parsed_df = json_df.withColumn("json_data", col("value")) \
                      .withColumn("review_id", regexp_extract(col("json_data"), r'"review_id"\s*:\s*"([^"]*)"', 1)) \
                      .withColumn("rating", regexp_extract(col("json_data"), r'"rating"\s*:\s*(\d+)', 1).cast("int")) \
                      .withColumn("text", regexp_extract(col("json_data"), r'"text"\s*:\s*"([^"]*)"', 1))

    # Filter for ratings >= 4 and apply negative word check
    inconsistent_reviews = parsed_df.filter((col("rating") >= 4) & (has_negative_word_udf_func(col("text")) == True)).select(
        col("review_id"), 
        col("rating"), 
        col("text").alias("negative_text_content")
    )

    # Write to Cassandra keyspace 'reviews_analysis' with table 'inconsistent_reviews'
    inconsistent_reviews.write \
        .mode("append") \
        .format("cassandra") \
        .option("keyspace", "reviews_analysis") \
        .option("table", "inconsistent_reviews") \
        .option("column_mapping", {"review_id": "review_id", "rating": "rating", "negative_text_content": "text"}) \
        .save()

    # For streaming, use saveToStream; for batch processing (if data is already loaded), use write.save()
except Exception as e:
    print(f"Error during pipeline execution: {e}")
