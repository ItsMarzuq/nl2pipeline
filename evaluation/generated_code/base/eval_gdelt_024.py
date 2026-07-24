from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count as cnt, lag, when, to_date, date_add, lit(0)

def calculate_weekly_percentage_change(spark):
    """
    Calculates weekly event counts for each actor1_country and computes 
    the percentage change compared to the previous week.
    
    Assumptions based on typical schema patterns:
    - Table name: 'actor_events' (adjust if different, e.g., provided in metadata)
    - Columns expected: 'actor_id', 'country_code', 'event_date'
    - If specific table/column names from metadata are needed, they should be substituted here.
    
    Steps:
    1. Load data into DataFrame.
    2. Group by actor_country and event_week to count events per week.
    3. Use lag function to get previous week's count for each country/actor group.
    4. Calculate percentage change using the formula: ((current - prev) / prev * 100).
       Handle division by zero or nulls gracefully (return 0 if no prior data).
    
    Returns a DataFrame with columns: actor_country, event_week, current_count, previous_count, pct_change
    
    Note: Replace 'actor_events' and column names ('actor_id', 'country_code', 'event_date') 
          with actual metadata-provided table/columns if available.
    """

    # Initialize Spark session (if not already initialized)
    spark = SparkSession.builder.appName("WeeklyEventChangeCalc").getOrCreate()

    try:
        # Load data - Replace with actual source/table name from metadata if provided
        df_events = spark.read.csv(
            "hdfs:///data/actor_events_raw", 
            header=True, 
            inferSchema=True
        )

        # Ensure required columns exist; adjust column names based on real schema
        # Expected: actor_id (or similar), country_code (or similar), event_date (string or timestamp)
        
        df = df_events.select(
            col("actor_id").alias("actor_country"),  # Replace with actual foreign key to country if needed
            col("country_code")                       # Or derived from actor table join
        )

        # If we need to link actors to countries via a separate 'actors' or 'countries' table:
        df = spark.read.csv(
            "hdfs:///data/actors_raw", 
            header=True, 
            inferSchema=True
        ).select("actor_id")

        actor_country_df = df_events.join(df, on="actor_id").dropDuplicates()

        # Parse date and extract week (YYYY-Www format)
        from pyspark.sql.functions import year, month, dayofweek
        
        def get_week(date_str):
            return f"{year(to_date(col('event_date')))}-{month(to_date(col('event_date')))}"  # Simplified: YYYY-MM

        actor_country_df = actor_country_df.withColumn("event_week", get_week(actor_country_df.col("event_date")))

        # Group by country and week to count events
        weekly_counts = (actor_country_df.groupBy(
            col("country_code"), 
            col("event_week")
        ).agg(cnt("*").alias("count"))).orderBy(col("country_code"), col("event_week"))

        # Use lag function to get previous week's count for each country group
        weekly_counts_with_prev = (weekly_counts.withColumn(
            "previous_count", 
            lag(col("count"), 1, lit(None)).over(partitions=col("country_code").alias("prev_country_id"))
        )).dropDuplicates()

        # Calculate percentage change: ((current - prev) / abs(prev)) * 100 if prev is not null else 0
        weekly_counts_with_pct = (weekly_counts_with_prev.withColumn(
            "pct_change", 
            when(col("previous_count").isNull(), lit(0)).otherwise((col("count") - col("previous_count")) / abs(col("previous_count")).cast("double") * 100)
        )).orderBy(col("country_code"), col("event_week"))

    except Exception as e:
        print(f"Error in pipeline execution: {e}")
    
    return weekly_counts_with_pct


# Execute the function and save result to a file or table if needed
result_df = calculate_weekly_percentage_change(spark)
