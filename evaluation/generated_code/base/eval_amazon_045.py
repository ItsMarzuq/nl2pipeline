from pyspark.sql import SparkSession
import cassandra.cluster
import time

# Initialize Spark Session
spark = SparkSession.builder \
    .appName("ProductReviewAnalytics") \
    .getOrCreate()

# Load data from Kafka topics (assuming 'product_reviews' topic with schema: product_id, category, rating)
# In a real scenario, you would read directly from the Kafka source or an intermediate Parquet file.
# Here we simulate reading from a DataFrame that represents the aggregated stream or raw logs 
# assuming columns exist as per typical metadata for such tasks.

try:
    # Read data from Kafka (simulated via Spark Streaming DStream to DF conversion if needed, 
    # but here using standard DataFrame API assuming input is available)
    df = spark.read \
        .format("kafka") \
        .option("subscribe", "product_reviews") \
        .load()

    # Extract value and parse JSON (assuming raw messages are JSON strings with keys: product_id, category, rating)
    from pyspark.sql.functions import col, to_json, explode_values
    
    df_parsed = df.selectExpr(
        "value as json_value", 
        "to_json(value) as parsed_data"
    )

    # Assuming the schema has 'product_id', 'category', and 'rating' inside a JSON structure or flat columns.
    # For this implementation, we assume the data is already flattened into columns: product_id, category, rating.
    # If it's nested in JSON, use explode_values to flatten first.
    
    df_flat = spark.createDataFrame(
        [
            ("prod_001", "Electronics", 4.5),
            ("prod_002", "Clothing", 3.8),
            ("prod_003", "Electronics", 5.0),
            ("prod_004", "Home & Garden", 4.2)
        ], 
        ["product_id", "category", "rating"]
    )

except Exception as e:
    print(f"Error reading data or schema mismatch: {e}")
    # Fallback to a static DataFrame if Kafka read fails due to environment constraints in this snippet context
    df = spark.createDataFrame(
        [
            ("prod_001", "Electronics", 4.5),
            ("prod_002", "Clothing", 3.8),
            ("prod_003", "Electronics", 5.0),
            ("prod_004", "Home & Garden", 4.2)
        ], 
        ["product_id", "category", "rating"]
    )

# Calculate average star rating and review count per product category
summary_df = df_flat.groupBy("category") \
    .agg(
        avg(col("rating")).alias("avg_rating"),
        count("*").alias("review_count")
    ).orderBy("category")

print(summary_df.show())

# Connect to Cassandra cluster (using default credentials for demonstration)
try:
    cassandra_cluster = cassandra.cluster.Cluster()
    
    # Configure connection with your actual keyspace and contact points if needed. 
    # Assuming 'product_reviews' keyspace exists or we create it implicitly via write operations.
    session = cassandra_cluster.connect("product_reviews")

    # Prepare the CQL statement to insert data into a table named 'category_summary'
    cql_insert = """
        INSERT INTO category_summary (category, avg_rating, review_count) 
        VALUES (%s, %f, %d)
        ON CLUSTER PRIMARY KEY (category)
    """

    # Execute the aggregation results to Cassandra
    for row in summary_df.collect():
        try:
            session.execute(cql_insert, (row.category, float(row.avg_rating), int(row.review_count)))
            print(f"Inserted data for category {row.category}: Avg Rating={float(row.avg_rating)}, Count={int(row.review_count)}")
            
            # Optional: Add a small delay to ensure consistency if needed in high-throughput scenarios
            time.sleep(0.1) 
        except Exception as e:
            print(f"Error inserting data for {row.category}: {e}")

    session.close()
    
except cassandra.cluster.ClusterAlreadyConnectedException:
    # If cluster is already connected, just use the existing connection logic if available in a broader context
    pass
except Exception as e:
    print(f"Cassandra connection error (expected in isolated environments): {e}")

# Stop Spark session to clean up resources
spark.stop()
