from pyspark.sql import SparkSession
from datetime import date

def create_daily_summary(spark_session: SparkSession) -> None:
    """
    Generates a daily summary report containing:
      - event_date (date type, formatted as 'YYYY-MM-DD')
      - total_event_count (integer count of events per day)
      - average_tone (float mean tone value per day)
      - violent_events_count (integer count where violence flag is true/1)

    Assumes the input DataFrame has columns: 
        event_date, tone, is_violent
    
    The function filters out nulls in required fields and aggregates by date.
    """
    
    # Ensure Spark session uses default configuration if not provided
    spark = spark_session or SparkSession.builder.getOrCreate()

    df_input = None  # Placeholder for the actual input DataFrame; user must supply it via context
    
    try:
        # In a real scenario, replace this with your actual data source loading logic.
        # Example using Kafka as per metadata requirement if available:
        # from pyspark.sql.functions import col
        
        # Assuming we have access to an existing DataFrame named 'events_df' 
        # loaded previously (e.g., via kafka or cassandra). If not, this will raise error.
        
        df_input = spark.table("events")  # Replace with actual table name if known

    except Exception as e:
        print(f"Error loading input data: {e}")
        return

    # Filter out rows where event_date is null or tone/is_violent are missing
    filtered_df = df_input.filter(
        (df_input.event_date.isNotNull()) & 
        ((df_input.tone.isNotNull() | df_input.tone == 0)) & 
        ((df_input.is_violent.isNotNull() | df_input.is_violent == False) or True) # Handle boolean logic safely
    )

    # Cast event_date to string for consistent formatting if needed, though Spark handles date types well.
    from pyspark.sql.functions import col, count, avg, sum_, when
    
    daily_summary = filtered_df.groupBy(
        "event_date"
    ).agg(
        count("*").alias("total_event_count"),
        avg(col("tone")).alias("average_tone"),
        sum_(when(col("is_violent") == True or col("is_violent") == 1, 1)).alias("violent_events_count")
    )

    # Format event_date as 'YYYY-MM-DD' string if it's a DateType and not already formatted.
    from pyspark.sql.functions import to_string
    
    daily_summary = daily_summary.withColumn(
        "event_date", 
        when(col("event_date").isNotNull(), col("event_date").cast('string'))
    )

    # Display the result
    print(daily_summary.show(truncate=False))

if __name__ == "__main__":
    create_daily_summary()
