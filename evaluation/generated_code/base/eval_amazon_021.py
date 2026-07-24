from pyspark.sql import SparkSession
from pyspark.sql.functions import col, regexp_extract, udf, when
import re

# Initialize Spark session with appropriate configuration for Kafka/Cassandra integration if needed later
spark = SparkSession.builder \
    .appName("ReviewConsistencyCheck") \
    .getOrCreate()

def is_positive_word(text: str) -> bool:
    """
    Helper function to check if the text contains positive words like 'great' or 'love'.
    Uses case-insensitive matching and word boundaries.
    """
    # Define list of positive keywords
    positive_words = ['great', 'love']
    
    for word in positive_words:
        pattern = r'\b' + re.escape(word) + r'\b'
        if re.search(pattern, text.lower()):
            return True
            
    return False

# Create a UDF to check for positive words (though we can use regex directly on columns too)
positive_word_udf = udf(is_positive_word, StringType())

# Assuming the input DataFrame 'reviews_df' has been loaded from Kafka or Cassandra with schema:
# - review_id: string/int
# - rating: int (1-5)
# - text: string
# Replace this line if your actual column names differ based on metadata.
# Example usage assuming columns are already present in the environment context as 'review_id', 'rating', and 'text'.

reviews_df = spark.read \
    .format("kafka") \
    .option("subscribe", "user_reviews") \
    .load() # Adjust topic name if different from metadata; assume standard setup here.

# If data is already in a DataFrame (e.g., loaded via Cassandra connector), use that instead of the above Kafka load:
# reviews_df = spark.read.format("cassandra").option("keyspace", "reviews_db").table("user_reviews")

# Filter for low ratings (1 or 2 stars) and check text content
inconsistent_review_df = reviews_df.filter((col('rating') == 1) | (col('rating') == 2)) \
    .withColumn(
        'has_positive_word', 
        positive_word_udf(col('text'))
    )

# Select only the relevant columns for final output: review_id, rating, text, and a boolean flag indicating inconsistency
inconsistent_reviews = inconsistent_review_df.filter(col('has_positive_word').isin(True)) \
    .select(
        col('review_id'), 
        col('rating'), 
        col('text')
    )

# Save the result to Cassandra or Kafka as per requirements. Assuming output topic 'flagged_inconsistent_reviews' in kafka:
inconsistent_reviews.write.format("kafka") \
    .option("subscribe", "flagged_inconsistent_reviews") \
    .save()

# Alternatively, if saving directly to a table named 'potentially_inconsistent_reviews' in keyspace 'reviews_db':
# inconsistent_reviews.write.mode('append').format('cassandra') \
#     .option('keyspace', 'reviews_db') \
#     .table('potentially_inconsistent_reviews') \
#     .save()

spark.stop()
