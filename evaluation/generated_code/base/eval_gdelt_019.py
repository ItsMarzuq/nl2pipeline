from pyspark.sql import SparkSession
from datetime import date, timedelta
import re

# Initialize Spark Session with default configuration (adjust as needed)
spark = SparkSession.builder \
    .appName("WeekdayVsWeekendEntertainmentVolume") \
    .getOrCreate()

def get_weekday_events(df):
    """Filter events occurring on weekdays."""
    # Assuming 'event_date' is a string in YYYY-MM-DD format or similar parseable date
    df = df.withColumn(
        "is_weekday", 
        (df.col("event_date").cast('date') >= date.today() - timedelta(days=5)) & \
        ((df.col("event_date") % 7) != 6).cast('boolean') # Assuming Monday is day 0, Saturday is day 6. Adjust logic based on actual data format if needed. 
    )
    
    # If event_date might be in the past relative to today's date for historical analysis:
    # A robust approach often involves calculating days since a reference point or using specific SQL functions.
    # Here, we assume 'event_date' is available and parseable as DateType via cast('date').
    
    return df.filter(df.col("is_weekday"))

def get_weekend_events(df):
    """Filter events occurring on weekends (Saturday/Sunday)."""
    # Similar logic to weekday but for weekend days. 
    # Assuming Saturday is 6 and Sunday is 0 in modulo arithmetic if Monday=1... 
    # Let's stick to a simpler check: day of week >= 5 or == 0 depending on Spark SQL default (Monday=0).
    # Standard Python/SQL logic often treats Mon-Sun as 0-6.
    
    return df.filter(df.col("is_weekday").not_())

def filter_entertainment_events(df):
    """Filter events related to entertainment actors."""
    # Assuming there is a column 'actor_category' or similar indicating the type of actor/event category.
    # If the schema has an explicit 'category', we check for keywords like 'Entertainment'.
    
    return df.filter(
        (df.col("actor_category").isin(['Entertainment'], null=False)) | 
        ((df.col('title').contains('entertainment')) & (df.col('genre') != None)).cast('boolean') # Fallback logic if category column is missing or ambiguous.
    )

def calculate_volumes(df):
    """Calculate the count of events for weekdays and weekends separately."""
    
    weekday_df = get_weekday_events(df)
    weekend_df = get_weekend_events(weekend_df)
    
    # Filter entertainment actors from both datasets before counting to ensure accuracy.
    # Note: The filtering logic above assumes specific column names based on common schemas. 
    # If the actual schema differs, adjust 'actor_category' or similar columns accordingly.
    
    weekday_entertainment = filter_entertainment_events(weekday_df)
    weekend_entertainment = filter_entertainment_events(weekend_df)
    
    volume_weekday = weekday_entertainment.count()
    volume_weekend = weekend_entertainment.count()
    
    return {
        "total_weekday_volume": int(volume_weekday),
        "total_weekend_volume": int(volume_weekend),
        "difference": int(volume_weekday - volume_weekend) if (volume_weekday > 0 or volume_weekend > 0) else None,
        "ratio": round((volume_weekday / max(1, volume_weekend)), 2) if volume_weekend != 0 else float('inf')
    }

# Example usage assuming a DataFrame 'events' exists with columns: 
# event_date (string or date), actor_category (string), title (string), genre (string).
# If you have actual data loaded into `df`, uncomment the line below and run calculate_volumes(df)
# df = spark.read.json("path/to/events.json") # Replace with your source

if __name__ == "__main__":
    # Placeholder for where the main DataFrame would be defined in a real pipeline.
    # This code structure is ready to accept any valid Spark DataFrame named 'df' 
    # that contains event data and actor information as described above.
    
    print("Pipeline execution requires an input DataFrame with columns: event_date, actor_category.")
    print("Please ensure the variable 'events_df' (or similar) holds your dataset before calling calculate_volumes().")
