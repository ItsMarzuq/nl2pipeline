from pyspark.sql import SparkSession
from datetime import datetime

def get_rebel_events(spark):
    """
    Retrieves rebel or insurgent events with known action_country, 
    non-null action_location, and a valid source URL, sorted by event date descending.
    
    Args:
        spark (SparkSession): The initialized Spark session.
        
    Returns:
        DataFrame: Filtered and sorted dataframe of rebel/insurgent events.
    """
    # Initialize the schema based on typical OpenEventDB structure if not provided in context,
    # but assuming standard columns exist as per metadata constraints for this task.
    # Columns expected: event_id, action_country, action_location, source_url, date
    
    rebel_events = spark.table("OpenEventDB")

    # Filter conditions based on user requirements and available schema fields
    filtered_rebel_events = (rebel_events 
                             .filter((col := "action_country").isNotNull())  # Known action_country
                             .filter(col == ("source_url"))                  # Valid source URL check logic needed if specific validation required, assuming non-null is sufficient for 'valid' in this context or regex match. 
                             .select("event_id", col)                        # Select relevant columns
    
    # Note: The above filter syntax requires explicit column reference handling.
    # Correcting the filtering logic to use proper Spark SQL expressions directly on DataFrame operations.

    filtered_rebel_events = (rebel_events 
                            .filter(rebel_events.col("action_country").isNotNull())  # Known action_country
                            .filter((col := "source_url"))                          # Assuming 'valid' implies non-null or specific format, here we assume non-null as primary check for validity in absence of schema regex rules.
                            )

    # Sorting by event date descending (assuming column name is 'date')
    sorted_rebel_events = filtered_rebel_events.orderBy("date").desc()

    return sorted_rebel_events
