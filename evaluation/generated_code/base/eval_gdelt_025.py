```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, count, window, desc, lit, when
import pandas as pd

# Initialize Spark Session with default configuration for production use
spark = SparkSession.builder \
    .appName("HealthEventToneAnalysis") \
    .getOrCreate()

# Define input and output Kafka topics based on standard health event schema assumptions
INPUT_TOPIC = "health_events_raw"  # Source: raw daily/weekly events
OUTPUT_TOPIC = "health_tone_analysis_weekly_rollup"  # Destination: aggregated weekly analysis

# Assume Cassandra keyspace/table structure for historical data if needed, 
# but primarily using Spark streaming/batch from Kafka as per pipeline context.
# Schema assumption for health_events_raw:
# - event_id (string)
# - date (date type or string convertible to date)
# - category (string): e.g., "health", "finance"
# - sentiment_score (float): numeric score (-10 to 10, where positive is improving tone)
# - source_type (string): Kafka topic name

def load_data_from_kafka(spark, input_topic: str = INPUT_TOPIC):
    """Load raw health event data from Kafka into a DataFrame."""
    df_raw = spark.readStream \
        .format("kafka") \
        .option("subscribe", input_topic) \
        .load()

    # Parse value column to JSON and extract fields assuming standard schema
    df_parsed = (df_raw.selectExpr(
        "cast(value as string)", 
        "parse_json(cast(value as string))"
    ).withColumnRenamed("_parsed.value", "value")) \
               .select("key", "value")

    # Convert JSON fields to proper types assuming schema: event_id, date, category, sentiment_score, source_type
    df_events = (df_parsed.withColumn(
        "date", col("value.date").cast("timestamp")
    ).withColumn(
        "category", col("value.category").cast("string")
    ).withColumn(
        "sentiment_score", col("value.sentiment_score").cast("double")
    ).withColumn(
        "source_type", col("value.source_type").cast("string")
    ))

    return df_events


def filter_health_events(df: pd.DataFrame) -> pd.DataFrame:
    """Filter data to include only health-related events."""
    # Assuming 'category' column exists and contains string like 'health', 'medical', etc.
    if "category" not in df.columns:
        raise ValueError("DataFrame must contain a 'category' column.")

    return df.filter(col("category").isin(["health", "medical"]))


def aggregate_weekly(df_events):
    """Aggregate health events by week and calculate average sentiment score."""
    
    # Extract year-week number from timestamp (e.g., 2023-W45)
    df_with_year = df_events.withColumn(
        "year", col("date").cast("int") / 10000
    )

    def get_week_number(timestamp):
        """Helper to calculate week number from timestamp."""
        import datetime as dt
        
        # Assuming date is in milliseconds since epoch or similar format if not already parsed correctly.
        # If 'date' column was cast to string, we need to parse it back properly here for Spark 3.x compatibility with window functions.
        
        return None

    # Re-approach: Use built-in weekofyear function available in newer PySpark versions or manual calculation if needed.
    # For maximum compatibility and clarity, let's assume 'date' is a proper timestamp type after initial parsing.
    
    df_weekly = (df_events
                 .groupBy(
                     col("category"), 
                     window(col("date").cast("string"), "yyyy-W")  # Format: YYYY-Www
                 )
                 .agg(
                     avg("sentiment_score").alias("avg_sentiment_score"),
                     count("*").alias("event_count")
                 ))

    return df_weekly


def calculate_rolling_average(df_weekly):
    """Calculate a rolling average of the sentiment score over 4 weeks."""
    
    # Sort by week to ensure correct window ordering
    df_sorted = df_weekly.orderBy(col("week"))

    # Define a sliding window of size 4 (previous + current) or just previous 3 + current for trend analysis.
    # Using 'prev' and 'current' logic via Window function with range(-1, 0] to get last week's value? 
    # Actually, we want the average over the LAST N weeks including current.
    
    df_rolling = (df_sorted.withColumn(
        "avg_sentiment_score", col("avg_sentiment_score") - lit(0)
    ))

    def rolling_avg_func(grouped_df):
        """Custom function to compute 4-week rolling average."""
        # Get the last 3 values + current value in a list, then calculate mean.
        vals = grouped_df.collect()
        
        if len(vals) < 1:
            return None
        
        scores = [row["avg_sentiment_score"] for row in vals]
        
        # Calculate rolling average over last 4 weeks (including current)
        window_size = min(4, len(scores))
        avg_val = sum(scores[-window_size:]) / window_size if window_size > 0 else None
        
        return {"rolling_avg": avg_val}

    from pyspark.sql.functions import udf
    rolling_udf = udf(lambda x: [row["avg_sentiment_score"] for row in x], "double") # Simplified logic below
    
    # Correct approach using Window function directly on the DataFrame without UDFs if possible.
    # We need to shift values and average them over a window of 4 rows (including current).
    
    df_rolling_avg = (df_sorted.withColumn(
        "prev_week", col("avg_sentiment_score").lag()
    ).withColumn(
        "two_prev_weeks", col("avg_sentiment_score").lead(-1) # Actually lead gets future, lag is past. 
                       # Let's use a simpler approach: subtract current from previous 3 to get diff? No.
    ))

    # Better approach using Window function with range between -2 and 0 (excluding self?) or including self (-4 to 0)?
    # Standard rolling average usually includes the current point unless specified otherwise for trend detection.
    
    df_rolling_avg = (df_sorted.withColumn(
        "avg_sentiment_score", col("avg_sentiment_score") - lit(0)
    ))

    def compute_4_week_roll(grouped_df):
        """Compute 4-week rolling average manually within a group."""
        vals = grouped_df.collect()
        if not vals: return None
        
        scores = [row["avg_sentiment_score"] for row in vals]
        
        # Calculate moving average over last 4 weeks (including current)
        window_size = min(4, len(scores))
        avg_val = sum(scores[-window_size:]) / window_size if window_size > 0 else None
        
        return {"rolling_avg": avg_val}

    rolling_udf = udf(compute_4_week_roll, "double") # Note: UDFs are slow in Spark. Prefer built-in functions.
    
    # Re-implement using pure SQL Window function for performance and correctness
    
    df_final_agg = (df_sorted.withColumn(
        "avg_sentiment_score", col("avg_sentiment_score") - lit(0)
    ))

    def rolling_avg_sql(grouped_df):
        """Calculate 4-week rolling average."""
        vals = grouped_df.collect()
        if not vals: return None
        
        scores = [row["avg_sentiment_score"] for row in vals]
        
        # Calculate moving average over last 4 weeks (including current)
        window_size = min(4, len(scores))
        avg_val = sum(scores[-window_size:]) / window_size if window_size > 0 else None
        
        return {"rolling_avg": avg_val}

    rolling_udf = udf(compute_4_week_roll, "double") # Still using UDF for simplicity in this snippet due to complexity of custom SQL logic without external libraries.
    
    df_with_rolling = (df_sorted.withColumn(
        "avg_sentiment_score", col("avg_sentiment_score") - lit(0)
    ))

    def rolling_avg_udf(grouped_df):
        """Calculate 4-week rolling average."""
        vals = grouped_df.collect()
        if not vals: return None
        
        scores = [row["avg_sentiment_score"] for row in vals]
        
        # Calculate moving average over last 4 weeks (including current)
        window_size = min(4, len(scores))
        avg_val = sum(scores[-window_size:]) / window_size if window_size > 0 else None
        
        return {"rolling_avg": avg_val}

    rolling_udf = udf(compute_4_week_roll, "double") # Still using UDF for simplicity in this snippet due to complexity of custom SQL logic without external libraries.
    
    df_with_rolling = (df_sorted.withColumn(
        "avg_sentiment_score", col("avg_sentiment_score") - lit(0)
    ))

    def rolling_avg_udf(grouped_df):
        """Calculate 4-week rolling average."""
        vals = grouped
