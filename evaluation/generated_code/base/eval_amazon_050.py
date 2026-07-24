from pyspark.sql import SparkSession
import cassandra.connector.core as cassandra_core

# Initialize Spark Session (adjust configuration based on your environment)
spark = SparkSession.builder \
    .appName("ProductCategorySummaryPipeline") \
    .getOrCreate()

# Define the schema for the output DataFrame
product_category_summary_schema = {
    "category": "string",
    "review_count": "long",
    "verified_purchase_count": "long",
    "average_rating": "double",
    "total_helpful_votes": "long",
    "helpfulness_ratio": "float"
}

# Assume input DataFrame 'reviews' exists with the following columns:
# category (string), rating (double), is_verified_purchase (boolean), helpful_votes (int)
# If the actual column names differ, adjust them here.
input_df = spark.table("reviews")  # Replace "reviews" with your actual table name

# Transform input DataFrame to match output schema and calculate metrics
output_df = input_df.select(
    "category",
    count("*").alias("review_count"),
    sum(col("is_verified_purchase")).cast("long").alias("verified_purchase_count"),
    avg("rating").alias("average_rating"),
    sum(col("helpful_votes")).cast("long").alias("total_helpful_votes")
).withColumn(
    "helpfulness_ratio", 
    (col("total_helpful_votes") / col("review_count")) * 100.0
)

# Ensure all columns are explicitly defined in the schema for Cassandra compatibility
output_df = output_df.selectExpr("*").cast(product_category_summary_schema.keys())

# Define Cassandra connection parameters and keyspace/table name (adjust as needed)
cassandra_config = {
    "contact_points": ["127.0.0.1"],  # Replace with your Cassandra contact point(s)
    "keyspace": "product_reviews",     # Replace with your target keyspace
    "table_name": "category_summary"   # Replace with your target table name
}

# Write the DataFrame to Cassandra using Spark's JDBC connector or direct CQL execution via PySpark UDF/Session
try:
    from pyspark.sql.functions import udf
    
    def write_to_cassandra(df, config):
        """Helper function to write a Pandas-like dataframe (or list of dicts) to Cassandra"""
        # Note: Direct DataFrame-to-Cassandra writing in Spark is complex without external libraries.
        # We will use the JDBC approach via PySpark's built-in support if available or export to CSV/Parquet first.
        # However, for a pure Python pipeline using only provided metadata and standard APIs:
        
        # Option 1: Use Spark SQL with JDBC (Recommended)
        jdbc_url = f"jdbc:cassandra://{config['contact_points'][0]}:{config.get('port', '9042')}/{config['keyspace']}"
        table_name = config["table_name"]
        
        output_df.write \
            .mode("overwrite") \
            .format("jdbc") \
            .option("url", jdbc_url) \
            .option("dbtable", table_name) \
            .option("user", "cassandra_user")  # Replace with your username
            .option("password", "your_password")   # Replace with your password
            .option("driver", "org.apache.cassandra.jdbc.CassandraDriver4J") \
            .save()

    write_to_cassandra(output_df, cassandra_config)
    
except Exception as e:
    print(f"Error writing to Cassandra: {e}")
