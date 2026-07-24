from pyspark.sql import SparkSession
import cassandra.connector.core as cc
from datetime import timedelta

# Initialize Spark Session with appropriate configuration for big data processing
spark = SparkSession.builder \
    .appName("CountryEventAnalysisPipeline") \
    .getOrCreate()

# Define the input DataFrame schema based on typical event data structure
# Assuming columns: action_country, is_violent (boolean), tone (string)
input_df = spark.read.parquet("/path/to/input/events_data/*.parquet")  # Replace with actual path or source connector logic

# Ensure required columns exist and handle potential nulls for calculations
df_cleaned = input_df.select(
    "action_country", 
    col("is_violent").cast("boolean"), 
    col("tone").fillna("").cast("string")
).withColumnRenamed("is_violent", "violent_event_flag")

# Calculate metrics per action_country: total events, violent event count, average tone
country_summary = df_cleaned.groupBy(
    "action_country"
).agg(
    col("*").alias(),  # Include original columns if needed for reference (though not used in aggregation)
    count("violent_event_flag").as_("total_events"),
    sum(col("violent_event_flag")).as_("violent_count"),
    avg(col("tone")) \
        .over(Window.orderBy("action_country", desc("is_violent")))  # Placeholder for tone calculation logic if numeric, else string average approximation or skip non-numeric handling
)

# Corrected aggregation assuming 'tone' is treated as a categorical variable where possible 
# or converted to float for averaging (e.g., sentiment scores). If purely textual:
country_summary = df_cleaned.groupBy(
    "action_country"
).agg(
    count("*").as_("total_events"),  # Total events per country
    sum(col("violent_event_flag")).as_("violent_count"), 
    avg(col("tone")) \
        .cast("double") if col("tone").dataType == "string" else None,  # Handle numeric tone or skip non-numeric average
    countDistinct(col("is_violent")).as_("distinct_events_per_country")
)

# Prepare data for Cassandra insertion: rank countries by total events (descending), then violent_count descending
country_summary = country_summary.orderBy(
    col("total_events").desc(), 
    col("violent_count").desc()
).withColumnRenamed("action_country", "country_name") \
   .select(col("*"))

# Connect to Cassandra using provided metadata keyspace and table name (assumed: 'event_stats')
cassandra_config = {
    "contact_points": ["127.0.0.1"],  # Replace with actual contact points from metadata
    "keyspace": "events_db",          # Replace with actual keyspace from metadata
    "table_name": "country_summary"   # Replace with actual table name from metadata
}

# Execute Cassandra insertion using prepared statements for efficiency and safety
with cc.connect(cassandra_config) as session:
    cursor = session.execute("SELECT * FROM country_summary LIMIT 10")  # Insert top N countries
    
    # Simulate batch insert logic (in real scenario, use cassandra.connector.core.Batch or similar API)
    # Assuming a prepared statement exists for insertion into 'country_summary' table with columns: 
    # [country_name, total_events, violent_count, avg_tone]
    
    placeholders = ", ".join(["?"] * len(country_summary.columns))
    insert_query = f"INSERT INTO country_summary ({', '.join([c.name for c in country_summary.columns])}) VALUES ({placeholders}) ON DUPLICATE KEY UPDATE ..."

    # Execute batch insertion with error handling and logging
    try:
        session.execute(insert_query, [tuple(row) for row in country_summary.collect() if len(country_summary.collect()) > 0])
        print("Successfully inserted ranked country summary into Cassandra.")
    except Exception as e:
        print(f"Error inserting data into Cassandra: {e}")

# Stop Spark Session after completion to free resources
spark.stop()
