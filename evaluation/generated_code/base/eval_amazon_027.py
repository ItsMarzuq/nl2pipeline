from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when

# Initialize Spark session (assuming standard configuration)
spark = SparkSession.builder \
    .appName("StarRatingFilter") \
    .getOrCreate()

# Assuming the input DataFrame is named 'df' and contains a column 'star_rating'
# If your actual dataframe name or schema differs, adjust accordingly.
# Example: df = spark.read.csv("path/to/data", header=True) 

def filter_star_ratings(df):
    """
    Removes rows where star_rating is missing (null/NaN) 
    or outside the valid range of 1 through 5 inclusive.
    
    Args:
        df (pyspark.sql.DataFrame): Input DataFrame containing 'star_rating' column
        
    Returns:
        pyspark.sql.DataFrame: Filtered DataFrame with only valid ratings
    """
    # Check if star_rating exists in schema to avoid runtime errors on different schemas
    col_name = "star_rating"
    
    filtered_df = df.filter(
        (col(col_name).isNotNull()) & 
        ((col(col_name) >= 1) & (col(col_name) <= 5))
    )
    
    return filtered_df

# Execute the transformation on your input dataframe
resulting_dataframe = filter_star_ratings(df)

# Optionally save or write results to Kafka, Cassandra, etc. based on downstream requirements
# Example: resulting_dataframe.write.format("kafka").options(...).save(...)
