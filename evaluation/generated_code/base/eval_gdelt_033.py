from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, lit, concat_ws, array_contains

# Initialize Spark session (adjust configuration as needed for your environment)
spark = SparkSession.builder \
    .appName("QuadClassValidationPipeline") \
    .getOrCreate()

# Define expected values for quad_class based on business logic or schema constraints
EXPECTED_QUAD_CLASSES = ["CLASS_A", "CLASS_B", "CLASS_C"]  # Replace with actual allowed classes if known dynamically

def validate_and_clean_data(df):
    """
    Validates the 'quad_class' column against a list of expected values.
    Removes rows where:
        - quad_class is missing or None
        - quad_class does not match any value in EXPECTED_QUAD_CLASSES
    
    Also ensures that required event identifiers are present (assuming standard schema columns like 'event_id').
    
    Parameters:
        df (pyspark.sql.DataFrame): Input DataFrame with at least 'quad_class' and an identifier column.
        
    Returns:
        pyspark.sql.DataFrame: Cleaned DataFrame with invalid rows removed.
    """
    
    # Check if quad_class is in the expected list; otherwise drop row
    valid_quad_classes = when(col("quad_class").isin(*EXPECTED_QUAD_CLASSES), lit(True)).otherwise(lit(False))
    
    # Assume 'event_id' or similar identifier column exists based on typical schema patterns. 
    # If your actual event identifier column name differs, replace "event_identifier" accordingly.
    has_event_identifier = col("event_identifier").isNotNull() and col("event_identifier") != ""

    # Filter out rows where quad_class is invalid OR missing event identifiers
    cleaned_df = df.filter(valid_quad_classes & has_event_identifier)
    
    return cleaned_df

# Example usage: Replace 'raw_data' with your actual input DataFrame source (e.g., from Kafka, Cassandra, or Parquet file)
# Assuming the raw data frame already exists in a variable named `raw_data` loaded via Spark sources.
cleaned_dataframe = validate_and_clean_data(raw_data)

# Optional: Save output to storage location (adjust path and format as needed for your environment)
# cleaned_dataframe.write.mode("overwrite").parquet("/path/to/output/validated_quads")
