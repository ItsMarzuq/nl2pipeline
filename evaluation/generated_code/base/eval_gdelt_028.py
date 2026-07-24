from pyspark.sql import SparkSession
import re

def standardize_actor_types(df):
    """
    Standardizes 'actor1_type1' and 'actor2_type1' columns by converting them 
    to uppercase and trimming surrounding whitespace.
    
    Args:
        df (pyspark.sql.DataFrame): Input DataFrame containing the actor type columns.
        
    Returns:
        pyspark.sql.DataFrame: Output DataFrame with standardized column values.
    """
    # Define a UDF for standardization if necessary, though Spark's built-in functions are preferred
    
    def normalize_string(s):
        return s.strip().upper()

    # Apply the transformation to both columns using map-like operations or direct function application
    df = df.withColumn("actor1_type1", f.upper(f.trim("actor1_type1"))) \
            .withColumn("actor2_type1", f.upper(f.trim("actor2_type1")))
    
    return df

# Initialize Spark Session (assuming standard configuration)
spark = SparkSession.builder.appName("ActorTypeStandardization").getOrCreate()

# Example usage assuming input DataFrame 'input_df' exists with columns 'actor1_type1' and 'actor2_type1'
if __name__ == "__main__":
    # Replace this line with your actual data loading logic if needed, e.g., reading from Kafka or Cassandra
    
    # Assuming the dataframe is already loaded into a variable named input_df
    output_df = standardize_actor_types(input_df)

    # Save to an appropriate sink (e.g., Parquet for further processing or storage in HDFS/S3/Cassandra/Spark SQL)
    # Example: saving as parquet file locally for demonstration purposes. 
    # In a real pipeline, you would replace this with writing back to Kafka topics or Cassandra tables based on your architecture.
    
    output_df.write.mode("overwrite").parquet("/tmp/output_actor_types")

# Note: Ensure that the columns 'actor1_type1' and 'actor2_type1' exist in the input DataFrame before running this script.
