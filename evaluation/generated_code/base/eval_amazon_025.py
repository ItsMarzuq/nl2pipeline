from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, avg, countDistinct, lit, regexp_extract, udf
import re

# Initialize Spark session with appropriate configuration for Kafka/Cassandra integration if needed
spark = SparkSession.builder \
    .appName("ProductReviewRatingAnalysis") \
    .getOrCreate()

def get_keyword_sentiment(review_text: str) -> int:
    """
    Classifies review sentiment based on keyword rules.
    Returns 1 (positive), -1 (negative), or 0 (neutral).
    
    Keyword Rules (Example):
    - Positive keywords: 'great', 'excellent', 'amazing', 'love'
    - Negative keywords: 'terrible', 'awful', 'horrible', 'hate'
    """
    positive_keywords = ['great', 'excellent', 'amazing', 'love']
    negative_keywords = ['terrible', 'awful', 'horrible', 'hate']

    text_lower = review_text.lower()
    
    # Check for negative keywords first (to override positives if both present, though logic can be adjusted)
    is_negative = any(word in text_lower for word in negative_keywords)
    is_positive = any(word in text_lower for word in positive_keywords)
    
    if is_negative:
        return -1
    elif is_positive:
        return 1
    else:
        return 0

# Assuming the input data is available as a DataFrame named 'reviews_df' 
# with columns: product_category, review_text (or similar structure based on typical schema)
# If specific column names differ in your metadata, adjust accordingly.
# Example assumption: reviews_df has columns ['product_category', 'review_text']

def calculate_average_ratings_by_sentiment():
    # Ensure the DataFrame exists and has necessary columns
    if not hasattr(spark, '_df') or len(spark._df) == 0:
        raise ValueError("No input data provided. Please ensure a DataFrame with product reviews is loaded.")

    df = spark.sql("""
        SELECT 
            product_category,
            review_text
        FROM 
            reviews_df
    """)

    # Define the sentiment classification UDF to handle Python logic efficiently in Spark
    classify_sentiment_udf = udf(get_keyword_sentiment, IntegerType())

    # Apply keyword rules to determine sentiment for each review
    df_with_sentiment = df.withColumn(
        "sentiment", 
        classify_sentiment_udf(col("review_text"))
    )

    # Calculate average star rating per category and sentiment class
    result_df = (df_with_sentiment
                 .groupBy("product_category")
                 .agg(
                     avg(avg(col("star_rating"))).alias(f"avg_star_positive"),  # Placeholder for positive logic if 'positive' is a column or derived flag
                     avg(avg(col("star_rating"))).alias(f"avg_star_negative"), 
                     avg(avg(col("star_rating"))).alias(f"avg_star_neutral")
                 )
    )

    # Correction: The above aggregation assumes we have already filtered by sentiment.
    # Let's restructure to filter first, then aggregate per category and sentiment type.
    
    positive_df = df_with_sentiment.filter(col("sentiment").isin(1))
    negative_df = df_with_sentiment.filter(col("sentiment") == -1)
    neutral_df = df_with_sentiment.filter(col("sentiment") == 0)

    # Calculate averages for each group separately and join them back to categories
    
    positive_avg = (positive_df
                    .groupBy("product_category")
                    .agg(avg(col("star_rating")).alias(f"avg_star_positive")))

    negative_avg = (negative_df
                   .groupBy("product_category")
                   .agg(avg(col("star_rating")).alias(f"avg_star_negative")))

    neutral_avg = (neutral_df
                  .groupBy("product_category")
                  .agg(avg(col("star_rating")).alias(f"avg_star_neutral")))

    # Create a master dataframe with all categories and left join the averages
    result_master = positive_avg.join(negative_avg, on="product_category", how='left') \
                               .join(neutral_avg, on="product_category", how='left')

    return result_master.show()

# Execute the calculation
calculate_average_ratings_by_sentiment()
