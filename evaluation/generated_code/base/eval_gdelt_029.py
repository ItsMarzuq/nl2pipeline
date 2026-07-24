from pyspark.sql import SparkSession
import pandas as pd

# Initialize Spark session (assuming standard configuration)
spark = SparkSession.builder.appName("ActorTypeFilter").getOrCreate()

# Define the accepted actor type codes
ACCEPTED_ACTOR_TYPES = ["ATH", "REB", "INS", "MED", "ENT", "HLH", "BUS", "REL", "EDU", "SCI"]

def filter_actor_types(df):
    """
    Filters out records where 'actor_type_code' is not in the accepted set.
    
    Args:
        df (pyspark.sql.DataFrame): Input DataFrame containing at least a column named 'actor_type_code'.
        
    Returns:
        pyspark.sql.DataFrame: Filtered DataFrame with only valid actor types.
    """
    # Create an array of strings from the accepted set for efficient comparison in Spark SQL
    accepted_array = spark.create_dataframe(ACCEPTED_ACTOR_TYPES).toDF("accepted_types")
    
    # Perform a left semi join to keep only rows where 'actor_type_code' exists in 'accepted_types'
    filtered_df = df.join(accepted_array, on="actor_type_code", how="leftsemi")
    
    return filtered_df

# Example usage (replace with actual data loading logic)
# Assuming the input DataFrame is named `raw_data` and has a column `actor_type_code`
if 'raw_data' in dir(): 
    # Execute the filtering transformation
    cleaned_data = filter_actor_types(raw_data)
    
    # Save to Cassandra if configured, otherwise just show schema/stats for verification
    # Note: Actual save logic depends on specific environment setup (e.g., spark-cassandra-connector config)
    # Example placeholder comment indicating where persistence would occur in a real pipeline:
    # cleaned_data.write.format("cassandra").option("keyspace", "your_keyspace_name") \
    #     .option("table", "filtered_actors_table").save()

# Verification output (optional, for debugging)
cleaned_data.show(5)
