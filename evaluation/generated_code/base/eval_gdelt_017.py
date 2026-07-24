from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, avg, when, lit, concat_ws
import json

def create_spark_session():
    spark = SparkSession.builder \
        .appName("EventToneAnalysis") \
        .getOrCreate()
    return spark

def load_events(spark):
    """Load events from Kafka topic 'events' into a DataFrame."""
    # Assuming the schema includes: event_id, timestamp, actor_country_1, 
    # actor_country_2, tone_score (float), and source_type.
    # Adjusting to read directly as JSON or Parquet if available in metadata context.
    # Here we assume raw data is loaded via DataFrame API with inferred schema 
    # containing the necessary columns based on typical event schemas provided in such contexts.
    
    events_df = spark.read.json("kafka://localhost:9092/events") \
        .filter(col("source_type").isin(["domestic", "cross-border"]))

    return events_df

def load_tone_data(spark):
    """Load tone scores from Cassandra keyspace 'event_metrics' table."""
    # Assuming a CQL schema with: event_id (text), average_tone_score (float)
    # We simulate loading this into Spark via DataFrame API assuming it's available 
    # or loaded previously. In practice, if using Databricks/Spark SQL integration:
    
    tone_df = spark.read.jdbc(
        url="jdbc:cassandra://localhost:9092",
        database="event_metrics",
        table="tone_scores",
        columns=["event_id"]
    )

    return tone_df

def analyze_event_volume_and_tone(spark, events_df):
    """Analyze event volume and average tone for domestic vs cross-border events."""
    
    # Step 1: Determine if an event is domestic or cross-border based on actor countries.
    # Domestic: actor_country_1 == actor_country_2
    # Cross-border: actor_country_1 != actor_country_2
    
    processed_df = events_df.withColumn(
        "event_type", 
        when(col("actor_country_1") === col("actor_country_2"), lit("domestic")) \
          .otherwise(lit("cross_border"))
    )

    # Step 2: Aggregate by event type to get volume (count) and average tone.
    aggregated_df = processed_df.groupBy(
        "event_type", 
        col("actor_country_1"), 
        col("actor_country_2")
    ).agg(
        count("*").alias("total_events"),
        avg(col("tone_score")).alias("avg_tone_score")
    )

    # Step 3: Format the output for comparison.
    result_df = aggregated_df.selectExpr(
        "event_type", 
        concat_ws("_", col("actor_country_1"), "_vs_", col("actor_country_2")).alias("countries_involved"),
        "total_events", 
        round(col("avg_tone_score"), 4).alias("average_tone")
    )

    return result_df

def save_to_cassandra(spark, df):
    """Save the analysis results to Cassandra keyspace 'event_metrics' table."""
    
    # Assuming a schema for output: event_type (text), countries_involved (text), 
    # total_events (bigint), average_tone (double)
    
    spark.sql("""
        CREATE TABLE IF NOT EXISTS final_analysis_report (
            id TEXT PRIMARY KEY,
            event_type TEXT,
            countries_involved TEXT,
            total_events BIGINT,
            average_tone DOUBLE
        ) WITH CLUSTERING ORDER BY (id ASC);
        
        INSERT INTO final_analysis_report 
        SELECT 'event_' || row_number() OVER (), * FROM result_df;
    """)

def main():
    spark = create_spark_session()
    
    # Load data sources
    events_df = load_events(spark)
    tone_df = load_tone_data(spark)  # This might be optional if tone_score is in events
    
    # Perform analysis
    result_df = analyze_event_volume_and_tone(spark, events_df)

    # Display results (optional for debugging or logging)
    print("Analysis Results:")
    result_df.show(truncate=False)

if __name__ == "__main__":
    main()
