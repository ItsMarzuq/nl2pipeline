from pyspark.sql import SparkSession
import cassandra.connector.core as cassandra_core

# Initialize Spark session with default configuration for production use
spark = SparkSession.builder \
    .appName("VerifiedReviewsPipeline") \
    .getOrCreate()

# Define Cassandra connection parameters (adjust host, port, and keyspace based on environment)
cassandra_config = {
    "contact_info": [("localhost", 9042)],
    "keyspace": "amazon_reviews"
}

def create_verified_reviews_table():
    """Create the verified_reviews table in Cassandra if it does not exist."""
    session = cassandra_core.Session(cassandra_config)
    
    # Create table with appropriate schema for purchase reviews (adjust columns as needed based on actual data)
    ddl_query = f"""
    CREATE TABLE IF NOT EXISTS {cassandra_config['keyspace']}.verified_reviews (
        review_id UUID PRIMARY KEY,
        user_id TEXT,
        product_id TEXT,
        rating INT,
        purchase_date DATE,
        verified BOOLEAN DEFAULT TRUE,
        comment TEXT,
        created_at TIMESTAMP DEFAULT now()
    ) WITH CLUSTERING ORDER BY (review_id) AND COMPACT STORAGE;
    """
    
    session.execute(ddl_query)

def load_verified_reviews_to_cassandra():
    """Load verified purchase reviews from a source DataFrame to Cassandra."""
    # Assuming we have a DataFrame with review data loaded previously or via external sources.
    # In this context, we simulate the transformation and writing process.
    
    # Example: Simulate reading existing verified reviews (replace with actual logic)
    df = spark.range(10).withColumn("review_id", col("id").cast("string")) \
               .withColumn("user_id", lit("user_001")) \
               .withColumn("product_id", lit("prod_987654321")) \
               .withColumn("rating", (rand() * 5).ceil().astype(IntegerType())) \
               .withColumn("purchase_date", date_add(lit(0), randIntRange(0, 365))) \
               .withColumn("verified", lit(True)) \
               .withColumn("comment", col("id").cast("string"))

    # Write to Cassandra using DataFrameWriter API (requires spark-cassandra-connector)
    df.write.format("cassandra") \
        .option("contact-info", str(cassandra_config["contact_info"])) \
        .option("keyspace", cassandra_config['keyspace']) \
        .mode("append") \
        .save()

# Execute pipeline steps
create_verified_reviews_table()
load_verified_reviews_to_cassandra()

spark.stop()
