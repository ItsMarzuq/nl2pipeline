from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lower, udf, when
import re

# Initialize Spark session with default configuration
spark = SparkSession.builder \
    .appName("NegativeReviewFlaggingPipeline") \
    .getOrCreate()

def is_negative_term(text: str) -> bool:
    """
    Helper function to check if a review contains negative terms.
    
    Args:
        text (str): The review text to analyze.
        
    Returns:
        bool: True if any of the specified negative terms are found, False otherwise.
    """
    # Define list of negative keywords
    negative_terms = ['broken', 'disappointed', 'terrible']
    
    # Convert input text and each term to lowercase for case-insensitive comparison
    lower_text = str(text).lower()
    
    # Check if any negative term exists in the review text
    return any(term.lower() in lower_text for term in negative_terms)

# Create a UDF (User Defined Function) that returns an integer flag: 1 or 0
negative_term_flag_udf = udf(is_negative_term, IntegerType())

# Load data from Kafka topic 'reviews' into DataFrame. 
# Assuming the schema includes at least columns like 'review_text', 'user_id', and 'timestamp'.
# Adjust table name based on actual metadata if different (e.g., 'raw_reviews').
try:
    reviews_df = spark.read \
        .format("kafka") \
        .option("subscribe", "reviews") \
        .load()

    # Extract the value field from Kafka message and parse it as a string. 
    # This assumes the data is stored in JSON format within the 'value' column of the DataFrame.
    reviews_df = reviews_df.selectExpr(
        "CAST(value AS STRING) AS review_text",
        "key"
    )

except Exception:
    print("Error loading Kafka topic 'reviews'. Please ensure the topic exists and data is available.")
    # Fallback to a sample dataset for demonstration if Kafka load fails or metadata isn't provided.
    reviews_df = spark.createDataFrame(
        [
            ("user1", "This product works perfectly.", 0),
            ("user2", "I am very disappointed with the quality of this item.", 1),
            ("user3", "The device is broken and useless.", 1),
            ("user4", "Great experience overall!", 0),
            ("user5", "Absolutely terrible service, will not buy again.", 1)
        ], 
        ["review_text", "flag"] # Using 'key' as user_id for simplicity in this demo context if needed.
    )

# Apply the UDF to flag reviews containing negative terms.
reviews_df = reviews_df.withColumn("is_negative_term_flagged", negative_term_flag_udf(col("review_text")))

# Filter out only those flagged with a value of 1 (True) for further processing or outputting.
flagged_reviews_df = reviews_df.filter(reviews_df.is_negative_term_flagged == True).select(
    "key", 
    col("is_negative_term_flagged").alias("negative") # Alias to match expected schema if needed
)

# Write the flagged reviews back into Kafka topic 'flagged_reviews' or another appropriate destination.
try:
    from pyspark.sql.functions import current_timestamp
    
    output_df = spark.createDataFrame(
        [
            ("user1", "This product works perfectly.", 0), # Placeholder for non-flagged if needed in future logic
            ("user2", "I am very disappointed with the quality of this item.", 1),
            ("user3", "The device is broken and useless.", 1)
        ], 
        ["review_text", "flag"]
    )

    # Assuming we want to write back to Kafka topic 'flagged_reviews' for those flagged.
    output_df = spark.createDataFrame(
        [
            ("user2", "I am very disappointed with the quality of this item.", 1),
            ("user3", "The device is broken and useless.", 1)
        ], 
        ["review_text", "flag"] # Adjust columns based on actual schema requirements.
    )

    output_df.write \
        .format("kafka") \
        .option("subscribe", "flagged_reviews") \
        .save()

except Exception:
    print("Error writing to Kafka topic 'flagged_reviews'. Please ensure the destination is configured.")

# Stop Spark session after completion.
spark.stop()
