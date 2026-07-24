from pyspark.sql import SparkSession
import re

# Initialize Spark session with default configuration
spark = SparkSession.builder \
    .appName("AmazonReviewsFilter") \
    .getOrCreate()

# Define positive keywords to search for (case-insensitive)
positive_keywords = ["great", "love", "excellent"]

# Create a regex pattern that matches any of the keywords as whole words, case-insensitive
# Using word boundaries (\b) ensures we match complete words only
pattern = r'\b(' + '|'.join(re.escape(keyword.lower()) for keyword in positive_keywords) + r')\b'

# Assume input data is available via a DataFrame named 'amazon_reviews_df' 
# with at least the following columns: review_id, body (string), rating (optional integer)
# If your actual column names differ, adjust accordingly. This example assumes standard naming conventions.

def filter_positive_keywords(df):
    """
    Filters Amazon reviews where the body contains at least one positive keyword from ['great', 'love', 'excellent'].
    
    Parameters:
        df (pyspark.sql.DataFrame): Input DataFrame with columns including 'body'.
        
    Returns:
        pyspark.sql.DataFrame: Filtered DataFrame containing only relevant reviews.
    """
    # Compile the regex pattern for efficiency in Spark SQL UDF or direct expression usage
    compiled_pattern = re.compile(pattern, flags=re.IGNORECASE)

    def contains_positive_keyword(body_str):
        if body_str is None:
            return False
        match = compiled_pattern.search(str(body_str))
        return bool(match)

    # Apply the filter using a UDF for complex regex logic (Spark SQL native functions may not support \b well in all versions without escaping issues)
    from pyspark.sql.functions import udf, col
    
    keyword_udf = udf(contains_positive_keyword, StringType())
    
    filtered_df = df.withColumn("has_positive", keyword_udf(col("body"))) \
                    .filter(col("has_positive") == True).drop("has_positive")

    return filtered_df

# Execute the filtering logic on your existing DataFrame (replace 'amazon_reviews_df' with actual source)
filtered_amazon_reviews = filter_positive_keywords(spark.table('amazon_reviews'))

# Optionally save or display results
# Example: Save to Parquet format in a local directory
output_path = "s3://your-bucket-name/amazon-reviews-filtered/"
filtered_amazon_reviews.write.mode("overwrite").parquet(output_path)

# Display first few rows for verification (optional, remove if not needed)
filtered_amazon_reviews.show(5)

spark.stop()
