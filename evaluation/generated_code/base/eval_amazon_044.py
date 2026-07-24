from pyspark.sql import SparkSession
import sys

def main():
    spark = SparkSession.builder \
        .appName("HighHelpfulReviewsPipeline") \
        .getOrCreate()

    # Read reviews from Kafka topic 'amazon_reviews' into a DataFrame
    try:
        df_reviews = spark.readStream \
            .format("kafka") \
            .option("subscribe", "amazon_reviews") \
            .load()
        
        # Parse the value column to extract JSON data (assuming messages are JSON)
        from pyspark.sql.functions import from_json, col
        
        schema_reviews = """
            id: string,
            user_id: string,
            product_id: string,
            review_text: string,
            helpful_votes: int,
            timestamp: long
        """
        
        df_parsed = df_reviews.selectExpr("value", "CAST(value AS STRING)") \
                           .withColumn("json_value", from_json(col("value"), schema_reviews)) \
                           .select(from_json(col("value"), schema_reviews).alias("*"))

    except Exception as e:
        print(f"Error reading Kafka data: {e}")
        sys.exit(1)

    # Filter reviews with more than 50 helpful votes
    df_filtered = df_parsed.filter(col("helpful_votes") > 50)

    # Write the filtered DataFrame to Cassandra table 'high_helpful_reviews' in keyspace 'amazon_reviews'
    try:
        sink_table_name = "high_helpful_reviews"
        
        from pyspark.sql.functions import current_timestamp
        
        df_filtered.writeStream \
            .format("cassandra") \
            .option("connection-url", sys.argv[1] if len(sys.argv) > 1 else "localhost:9042") # Default to localhost, can be overridden via arg or env var
            .option("keyspace", "amazon_reviews")
            .option("table", sink_table_name)
            .option("column.mapping", f"id:{sink_table_name}.id,user_id:{sink_table_name}.user_id,product_id:{sink_table_name}.product_id,review_text:{sink_table_name}.review_text,helpful_votes:{sink_table_name}.helpful_votes,timestamp:{sink_table_name}.timestamp")
            .option("mode", "append") \
            .start()

        # Wait for the stream to terminate (for testing purposes) or run indefinitely in production
        df_filtered.writeStream.awaitTermination()

    except Exception as e:
        print(f"Error writing to Cassandra: {e}")
        sys.exit(1)

if __name__ == "__main__":
    main()
