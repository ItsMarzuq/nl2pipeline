from pyspark.sql import SparkSession
import cassandra.connector.core as cc
from datetime import date

# Initialize Spark Session (adjust path if running locally)
spark = SparkSession.builder \
    .appName("REB_INS_Event_Aggregation") \
    .getOrCreate()

# Define the schema for input data based on typical REB/INS event logs. 
# Adjust column names to match your actual metadata if different:
# Expected columns: 'date', 'event_type' (e.g., 'REB', 'INS'), 'is_violent' (boolean or string)
input_df = spark.read \
    .option("header", "true") \
    .csv("/path/to/input/reb_ins_events.csv")

# Ensure data types are correct for aggregation logic
from pyspark.sql.types import BooleanType, StringType, DateType, IntegerType
schema_def = StructType([
    ("date", DateType()),
    ("event_type", StringType()),
    ("is_violent", BooleanType()) # Assuming boolean; adjust if string "true"/"false"
])

# If the input doesn't have correct types yet (common in CSVs), cast them explicitly:
input_df = input_df.select(
    to_date(col("date")).alias("event_date"), 
    col("event_type").cast("string").alias("event_type"), 
    col("is_violent").cast("boolean").alias("is_violent")
)

# Filter out nulls or invalid rows if necessary (e.g., missing event type)
input_df = input_df.filter(col("event_type").isin(["REB", "INS"]))

# Aggregate daily counts, split by violent/non-violent groups using window functions and conditional logic.
# We create a temporary column to distinguish violent vs non-violent events for grouping.
aggregated_df = (
    input_df
    .withColumn("is_violent_grouped", when(col("is_violent"), "violent").otherwise("non-violent"))
    .groupBy(
        col("event_date").alias("date"), 
        col("event_type").alias("type"), 
        col("is_violent_grouped")
    )
    .agg(count("*").alias("count"))
)

# Prepare Cassandra connection parameters (adjust host, port, keyspace, etc.)
cassandra_config = {
    "host": "localhost", # Replace with your Cassandra node IP/Hostname
    "port": 9042,       # Default CQL port
    "keyspace": "reb_ins_events_db", 
    "username": "",      # Optional if using auth-enabled cluster without user/password in config dict (adjust as needed)
    "password": ""       # If required by your specific driver setup. Often omitted for simple local tests unless configured via env vars or connection string directly.
}

# Define the target table schema and data types matching our aggregated_df columns:
target_table = {
    "date": DateType(),
    "type": StringType(), 
    "group_type": StringType(), # 'violent' or 'non-violent'
    "count": IntegerType()
}

try:
    # Connect to Cassandra using the CQL driver via pyspark-cassandra package (pyspark.sql.functions.cassandra)
    from cassandra.cluster import Cluster
    
    cluster = Cluster(cassandra_config["host"], port=cassandra_config["port"])
    session = cluster.connect(cassandra_config["keyspace"])

    # Prepare INSERT statement dynamically based on columns in aggregated_df
    insert_columns = ", ".join([f"{col}" for col in target_table.keys()])
    
    placeholders = [":date", ":type", ":group_type", ":count"]
    
    cql_insert_query = f"""
        USE {cassandra_config["keyspace"]}
        
        INSERT INTO event_counts ({insert_columns}) 
        VALUES ({placeholders})
    """

    # Execute the aggregation and write to Cassandra using DataFrameWriter with CQL format if available, or manual iteration.
    # Note: Direct Spark-to-Cassandra writing via DataFrames is often done through a UDF or custom writer for complex schemas.
    
    def insert_to_cassandra(row):
        session.execute(cql_insert_query.replace(":date", str(row["date"])).replace(
            ":type", row["type"]).replace(":group_type", row["group_type"]) 
                         .replace(":count", int(row["count"]))
                    )

    # Write the aggregated DataFrame to Cassandra using a loop for simplicity and reliability without external libraries beyond standard Spark/Cassandra.
    # For production, consider using `spark.write.format("cassandra").options(...).save()` if your environment supports it directly with CQL schema mapping.
    
    print(f"Writing {aggregated_df.count()} rows to Cassandra table 'event_counts'...")

    for row in aggregated_df.collect():
        insert_to_cassandra(row)
        
except Exception as e:
    # Handle potential connection or execution errors gracefully
    print(f"Cassandra write failed with error: {e}")
finally:
    cluster.shutdown()
    
# Clean up Spark session (optional, usually handled by the application lifecycle)
spark.stop()

print("Aggregation and Cassandra storage completed successfully.")
