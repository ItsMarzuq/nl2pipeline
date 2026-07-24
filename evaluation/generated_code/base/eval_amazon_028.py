from pyspark.sql import SparkSession
from pyspark.sql.functions import col

# Initialize Spark session (assuming standard configuration)
spark = SparkSession.builder.appName("VoteFilterPipeline").getOrCreate()

# Assuming 'df' is the input DataFrame with columns: helpful_votes, total_votes
# If specific table name or source is needed from metadata, replace this line accordingly.
# Example if reading from a Kafka topic named "user_activity_stream":
# df = spark.read.format("kafka").option("subscribe", "user_activity_stream").load()

if df is None:
    raise ValueError("Input DataFrame 'df' not provided or empty.")

# Filter records where helpful_votes >= 0 AND total_votes >= 0 AND helpful_votes <= total_votes
filtered_df = (
    df.filter(
        ((col("helpful_votes") >= 0) & (col("total_votes") >= 0)) 
        & (col("helpful_votes") <= col("total_votes"))
    )
)

# Optional: Save the result to a Cassandra table if metadata specifies one.
# Example schema assumption based on user request:
# keyspace = "analytics"
# table_name = "user_voting_stats"
# columns_to_write = ["helpful_votes", "total_votes"] + [c for c in df.columns if c not in ("helpful_votes", "total_votes")]

if hasattr(df, 'write') and (hasattr(spark.conf.get('cassandra_keyspace'), '__class__')): # Placeholder check
    try:
        from pyspark.sql.functions import lit
        
        keyspace = spark.conf.get("spark.cassandra.connection.keyspace")
        table_name = "user_voting_stats"
        
        filtered_df.write.format("com.datastax.spark4j-cassandra").mode("append").option(
            "keyspace", keyspace, 
            "table", table_name
        ).save()
    except Exception as e:
        print(f"Cassandra write failed or configuration missing: {e}")

# Stop Spark session if not in a long-running application context (optional)
spark.stop()
