import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when

def main():
    spark = SparkSession.builder \
        .appName("AmazonReviewsFilter") \
        .getOrCreate()

    # Read the Amazon reviews dataset (assuming a DataFrame named 'reviews' is available)
    # If reading from Kafka or Cassandra, adjust the source accordingly.
    # For this example, we assume data is loaded into a Spark DataFrame called 'df'.
    
    df = spark.read.parquet("s3://amazon-reviews-data/")  # Placeholder for actual data source
    
    # Filter verified purchases and star rating >= 4
    filtered_df = df.filter(
        (col('verified_purchases') == True) & 
        (col('star_rating').isin([1,2,3]) | col('star_rating').isnull()).not()
    )

    print("Filtered reviews count:", filtered_df.count())

if __name__ == "__main__":
    main()
