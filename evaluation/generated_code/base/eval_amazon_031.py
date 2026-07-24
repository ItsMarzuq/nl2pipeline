from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, udf
import re

# Initialize Spark session (assuming standard configuration)
spark = SparkSession.builder \
    .appName("Standardize Verified Purchase") \
    .getOrCreate()

def parse_verified_purchase(value):
    """
    Standardizes verified_purchase values to boolean.
    
    Handles various string representations of truthy/falsy values:
    - Truthy: 'true', 'yes', '1', 'on', 't' (case-insensitive)
    - Falsy: 'false', 'no', '0', 'off', 'f' (case-insensitive)
    - Invalid/Uninterpretable: anything else -> returns None
    
    Args:
        value: The input string or boolean to parse.
        
    Returns:
        bool if interpretable, otherwise None.
    """
    # Handle already boolean values
    if isinstance(value, bool):
        return value
        
    # Convert to lowercase for case-insensitive comparison
    str_val = str(value).lower().strip()
    
    truthy_values = {'true', 'yes', '1', 'on', 't'}
    falsy_values = {'false', 'no', '0', 'off', 'f'}
    
    if str_val in truthy_values:
        return True
    elif str_val in falsy_values:
        return False
    
    # If it doesn't match any known pattern, consider it uninterpretable (return None)
    return None

# Define UDF for parsing
parse_udf = udf(parse_verified_purchase)

# Assuming the input DataFrame is named 'input_df' and has a column 'verified_purchase'
# You should replace this with your actual dataframe name if different.
try:
    # Apply standardization using the UDF
    standardized_dataframe = input_df.withColumn(
        "standardized_verified_purchase", 
        parse_udf(col("verified_purchase"))
    )

    # Filter out rows where verified_purchase cannot be interpreted (is None)
    cleaned_dataframe = standardized_dataframe.filter(~col("standardized_verified_purchase").isNull())

    # Optional: Drop the original column and keep only the standardized one if desired, 
    # or rename it to match expected schema. Here we assume you want 'verified_purchase' as boolean.
    
    final_output_df = cleaned_dataframe.withColumnRenamed(
        "standardized_verified_purchase", 
        "verified_purchase"
    )

    # Save output (adjust path and format based on requirements, e.g., Parquet or JSON)
    # Example: saving to a file system location. Replace with your actual sink configuration.
    final_output_df.write.mode("overwrite").parquet("/path/to/output/verified_purchases")

except Exception as e:
    print(f"Error processing data: {e}")
