from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, count, when

def create_pipeline(spark):
    # Initialize the pipeline with a sample DataFrame assuming 'actor1_country' and 'tone' columns exist
    # In a real scenario, this would be replaced by actual data loading logic (e.g., reading from Kafka or Cassandra)
    
    df = spark.createDataFrame(
        [
            ("USA", "positive"),
            ("France", None),  # Missing tone value example
            ("Germany", "neutral"),
            ("Spain", ""),     # Empty string treated as missing if configured, otherwise kept. 
                              # Assuming empty strings are considered valid for now unless schema specifies null handling explicitly.
                              # However, the requirement says 'excluding missing country values', not tone.
        ],
        ["actor1_country", "tone"]
    )

    # Filter out rows where actor1_country is NULL or empty string (treating empty as missing)
    df_filtered = df.filter(col("actor1_country").isNotNull() & col("actor1_country") != "")

    # Group by actor1_country and calculate event count and average tone
    result_df = df_filtered.groupBy("actor1_country").agg(
        count("*").alias("event_count"),
        avg(col("tone")).alias("average_tone")
    )

    return result_df

# Example execution (uncomment to run)
if __name__ == "__main__":
    spark = SparkSession.builder.appName("ActorCountryToneAnalysis").getOrCreate()
    
    # Note: In production, replace the hardcoded DataFrame creation with actual data loading from Kafka/Cassandra.
    # For instance, if reading from a topic 'actor_events' in schema (actor1_country, tone):
    # df = spark.read.format("kafka") \
    #     .option("subscribe", "actor_events") \
    #     .load()

    pipeline_result = create_pipeline(spark)
    
    # Display the result to verify logic
    pipeline_result.show(truncate=False)
