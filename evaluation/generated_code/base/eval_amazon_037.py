from pyspark.sql import SparkSession
from datetime import date
import re

spark = SparkSession.builder.appName("ReviewCleaner").getOrCreate()

# Assuming raw data is available in a DataFrame named 'raw_reviews' with columns: 
# ['review_id', 'date_str', 'rating_str', 'vote_count_str']
# If the actual column names differ, adjust accordingly.
# Example input format for date_str: "2023-10-05" or invalid strings like "N/A", ""
# rating_str could be numeric (e.g., 4) or text ("four")
# vote_count_str similar to rating

def clean_date(date_str):
    """Converts string date to valid date object, returns None if invalid."""
    try:
        return date.fromisoformat(date_str.strip())
    except ValueError:
        # Attempt parsing common formats like "Oct 5, 2023" or similar
        match = re.match(r'(\w+)\s+(\d{1,2}),?\s*(\d{4})', str(date_str))
        if match:
            month_name, day, year = match.groups()
            months = {
                'january': 1, 'february': 2, 'march': 3, 'april': 4, 'may': 5, 
                'june': 6, 'july': 7, 'august': 8, 'september': 9, 'october': 10,
                'november': 11, 'december': 12
            }
            month = months.get(month_name.lower())
            if month:
                return date(int(year), int(month), int(day))
        return None

def clean_rating(rating_str):
    """Converts rating string to float between 0 and 5, returns None if invalid."""
    try:
        val = float(str(rating_str).strip())
        if not (1 <= val <= 5):
            return None
        return round(val, 2)
    except ValueError:
        # Try mapping text to number
        word_to_num = {
            'one': 1.0, 'two': 2.0, 'three': 3.0, 'four': 4.0, 'five': 5.0,
            'star_one': 1.0, 'star_two': 2.0, 'star_three': 3.0, 
            'star_four': 4.0, 'star_five': 5.0
        }
        val = word_to_num.get(str(rating_str).strip().lower())
        if val:
            return round(val, 2)
        return None

def clean_vote_count(vote_count_str):
    """Converts vote count string to int >= 0, returns None if invalid."""
    try:
        val = int(str(vote_count_str).strip())
        if val < 0:
            return None
        return abs(val) # Ensure non-negative even if negative sign was present
    except ValueError:
        word_to_num_votes = {
            'zero': 0, 'one': 1, 'two': 2, 'three': 3, 'four': 4, 
            'five': 5, 'ten': 10, 'hundred': 100 # Adjust based on actual vocabulary if needed
        }
        val = word_to_num_votes.get(str(vote_count_str).strip().lower())
        if val:
            return int(val)
        return None

# Apply cleaning functions to the raw data
cleaned_reviews = (raw_reviews
    .withColumn("date", udf(clean_date)) # Replace 'udf' with actual UDF implementation or use lambda in newer Spark versions
       .selectExpr(
           "review_id as review_id, 
            date_str as original_date,
            to_json_struct(map(array('cleaned_date', cleaned_rating, clean_vote_count), array(col('date'), col(rating_str), col(vote_count_str))))" # Placeholder for actual UDF usage below
    
    .withColumn("cleaned_date", udf(clean_date)) 
    .withColumn("cleaned_rating", udf(clean_rating))
    .withColumn("clean_vote_count", udf(clean_vote_count))
)

# Filter out rows with missing or invalid data after cleaning
valid_reviews = cleaned_reviews.filter(
    (col('cleaned_date').isNotNull()) & 
    (col('cleaned_rating').isNotNull()) & 
    (col('clean_vote_count').isNotNull())
).select("review_id", "date", "rating", "vote_count")

# Write to Parquet format
valid_reviews.write.mode("overwrite").parquet("/path/to/output/parquet/reviews_cleaned/")

spark.stop()
