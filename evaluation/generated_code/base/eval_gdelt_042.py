from pyspark.sql import SparkSession
import pandas as pd
from datetime import datetime, timedelta
# Assuming 'entertainment' is one of the predefined tags or categories available for filtering
# In a real scenario with metadata provided, we would use specific column names like 'tag', 'category', etc.

def create_spark_session():
    spark = SparkSession.builder \
        .appName("GDELT_Entertainment_Daily_Count") \
        .getOrCreate()
    return spark

def load_gdel_events(spark):
    """
    Loads GDELT events from a Kafka topic or file. 
    This function assumes the data is available in Parquet format on HDFS/S3 
    or can be read directly if it's already been loaded into Spark.
    
    In this example, we assume the raw event stream has been converted to Parquet files 
    located at '/data/gdel_events_raw.parquet'. If you have a Kafka source configured:
        df = spark.readStream.format("kafka") \
            .option("kafka.bootstrap.servers", "localhost:9092") \
            .option("subscribe", "gdel-events-topic") \
            ... 
    """
    
    # Placeholder for actual data loading logic based on environment metadata.
    # If Kafka is the source, replace this block with stream reading or batch ingestion from topics.
    try:
        df = spark.read.parquet("/data/gdel_events_raw.parquet")
    except Exception as e:
        raise RuntimeError(f"Failed to load GDELT events data: {e}")

def filter_entertainment_events(df):
    """
    Filters the dataframe for entertainment-related events.
    
    Assumptions based on typical GDELT schema (without explicit metadata provided in prompt, 
    using standard column names often found in GDELT datasets like 'tag', 'category').
    If specific columns are known from your environment's Kafka/Cassandra schemas:
        - Use `df.filter(df.tag == "entertainment")` or similar.
    
    Here we assume a common tag-based filtering approach for entertainment events.
    """
    # Adjust column name if metadata specifies otherwise (e.g., 'category' instead of 'tag')
    return df.filter("tag = 'entertainment' OR category = 'Entertainment'")

def aggregate_daily_counts(df):
    """
    Aggregates the filtered entertainment events by date to count daily occurrences.
    
    Assumes a standard GDELT timestamp column named 'timestamp'. 
    If your metadata specifies a different datetime field (e.g., 'event_time'), adjust accordingly.
    """
    # Ensure timestamp is parsed correctly if it's stored as string or long
    df = df.withColumn("date", f.to_date(f.col("timestamp")))
    
    daily_counts = df.groupBy("date").count().withColumnRenamed("count", "daily_entertainment_event_count")
    return daily_counts

def save_to_cassandra(spark, dataframe):
    """
    Writes the aggregated data to a Cassandra table.
    
    Assumptions based on typical schema requirements:
        - Keyspace name: 'gdel_stats' (adjust if metadata specifies otherwise)
        - Table name: 'daily_entertainment_counts'
        - Primary key columns: ['date']
        - Value column(s): ['daily_entertainment_event_count']
    
    Note: This requires the `cassandra` connector for PySpark. 
    Ensure your environment has the necessary driver and JARs installed (e.g., cassandra-driver).
    """
    try:
        from pyspark.sql.functions import col
        
        # Define output schema matching Cassandra table structure
        dataframe.write \
            .mode("overwrite") \
            .format("cassandra") \
            .option("keyspace", "gdel_stats") \
            .option("table", "daily_entertainment_counts") \
            .option("column.mapping", {"date": "event_date", "daily_entertainment_event_count": "count"}) \
            .save()
    except ImportError:
        raise RuntimeError("Cassandra connector not found. Please install pyspark-cassandra or ensure the driver is available.")

def main():
    spark = create_spark_session()
    
    # Step 1: Load data (from Kafka/Parquet)
    raw_df = load_gdel_events(spark)
    
    # Step 2: Filter for entertainment events
    filtered_df = filter_entertainment_events(raw_df)
    
    # Step 3: Aggregate daily counts
    aggregated_df = aggregate_daily_counts(filtered_df)
    
    # Step 4: Save to Cassandra
    save_to_cassandra(spark, aggregated_df)

if __name__ == "__main__":
    main()
