from pyspark.sql import SparkSession
from datetime import datetime
import re

def parse_gdel_event_date(date_str):
    """Attempts to parse the GDELT event_date string into a Python datetime object."""
    if not date_str:
        return None
    
    # Common formats found in GDELT data, trying them sequentially.
    # Format 1: YYYY-MM-DD (Most common)
    format_1 = "%Y-%m-%d"
    
    try:
        dt = datetime.strptime(date_str.strip(), format_1)
        return dt
    except ValueError:
        pass
    
    # Fallback to other potential formats if needed, though GDELT is usually YYYY-MM-DD.
    # Example fallback for "DD/MM/YYYY":
    format_2 = "%d/%m/%Y"
    
    try:
        dt = datetime.strptime(date_str.strip(), format_2)
        return dt
    except ValueError:
        pass
    
    return None

def main():
    spark = SparkSession.builder.appName("GDELT_Date_Cleanup").getOrCreate()
    
    # Assuming the input DataFrame is named 'gdel_events' and contains a column 'event_date'.
    # If your schema differs, adjust the dataframe name or column names accordingly.
    df = spark.read.parquet("/path/to/gdel_data") 
    
    # Ensure we have the event_date column (case-insensitive check for robustness)
    if "event_date" not in [c.lower() for c in df.columns]:
        raise ValueError("Column 'event_date' not found in DataFrame. Available columns: {}".format(df.columns))

    def filter_valid_dates(row):
        """Filter logic to keep only rows where event_date is valid."""
        date_str = row.get('event_date')
        
        # If the column exists but is null, treat it as invalid for this specific requirement
        if not isinstance(date_str, str) or len(str(date_str).strip()) == 0:
            return False
        
        parsed_dt = parse_gdel_event_date(date_str)
        
        # Keep row only if a valid datetime was successfully parsed
        return parsed_dt is not None

    df_filtered = df.filter(filter_valid_dates)
    
    # Save the cleaned data to Cassandra (assuming keyspace 'gdel_clean' and table 'events')
    # Schema: event_date, id, description, etc. (adjust based on actual metadata if provided elsewhere)
    try:
        from pyspark.sql.functions import col
        
        df_filtered.write \
            .format("com.datastax.spark.connector.cassandra") \
            .option("keyspace", "gdel_clean") \
            .option("table_name", "events") \
            .mode("overwrite") \
            .save()
    except Exception as e:
        # Fallback to Parquet if Cassandra connector is not configured in the environment metadata context provided here.
        df_filtered.write.parquet("/path/to/cleaned_gdel_data/")

if __name__ == "__main__":
    main()
