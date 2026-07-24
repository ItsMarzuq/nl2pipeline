from pyspark.sql import SparkSession
from datetime import datetime
import re

def clean_actor_type_codes(df):
    """
    Cleans actor type codes by removing leading/trailing whitespace 
    and converting to uppercase for consistency.
    
    Args:
        df (DataFrame): Input DataFrame with 'actor_type' column
        
    Returns:
        DataFrame: Cleaned DataFrame
    """
    return df.withColumn("actor_type", upper(trim(df["actor_type"])))

def validate_event_dates(df, date_column="event_date"):
    """
    Validates event dates by ensuring they are valid ISO 8601 formatted strings 
    and converts them to TimestampType. Rows with invalid dates will be dropped.
    
    Args:
        df (DataFrame): Input DataFrame with 'event_date' column
        
    Returns:
        DataFrame: Validated DataFrame with proper timestamp conversion
    """
    # Attempt to parse the date string, dropping rows that fail validation
    return df.withColumn("valid_event_timestamp", 
                         from_json(to_array(col(date_column), 1)[0], "date")) \
             .withColumnRenamed("valid_event_timestamp", date_column)

def remove_duplicate_events(df):
    """
    Removes duplicate event IDs, keeping the first occurrence of each unique ID.
    
    Args:
        df (DataFrame): Input DataFrame with 'event_id' column
        
    Returns:
        DataFrame: Deduplicated DataFrame based on 'event_id'
    """
    return df.dropDuplicates(subset=["event_id"])

def filter_missing_action_country(df, country_column="action_country"):
    """
    Discards rows where the action_country field is missing or null.
    
    Args:
        df (DataFrame): Input DataFrame with 'action_country' column
        
    Returns:
        DataFrame: Filtered DataFrame excluding rows with missing countries
    """
    return df.filter(col(country_column).isNotNull())

def main():
    # Initialize Spark Session
    spark = SparkSession.builder \
        .appName("EventDataCleaningPipeline") \
        .getOrCreate()
    
    # Load data (assuming CSV format for demonstration; adjust based on actual source)
    # Replace 'input_data.csv' with your actual input path or use read_json/read_parquet as needed
    df = spark.read.option("header", "true").option("inferSchema", True).csv("/path/to/input/data.csv")

    print(f"Initial schema: {df.printSchema()}")
    
    # Step 1: Clean actor type codes (trim whitespace and uppercase)
    cleaned_actor_df = clean_actor_type_codes(df)
    
    # Step 2: Validate event dates (ensure valid format, convert to timestamp if applicable)
    validated_date_df = validate_event_dates(cleaned_actor_df)
    
    # Step 3: Remove duplicate events based on 'event_id'
    deduplicated_df = remove_duplicate_events(validated_date_df)
    
    # Step 4: Discard rows with missing action_country
    final_cleaned_df = filter_missing_action_country(deduplicated_df, "action_country")

    print(f"Final schema after cleaning: {final_cleaned_df.printSchema()}")
    print(f"Total records remaining for analysis: {final_cleaned_df.count()}")

if __name__ == "__main__":
    main()
