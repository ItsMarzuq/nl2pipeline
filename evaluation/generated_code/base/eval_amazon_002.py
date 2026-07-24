from pyspark.sql import SparkSession
import sys

def main():
    spark = SparkSession.builder.appName("ReviewFilterPipeline").getOrCreate()

    # Load reviews data from Kafka topic 'reviews-topic' into a DataFrame
    # Assuming the schema includes: product_id, rating, headline, helpful_votes (as integer)
    try:
        df_reviews = spark.readStream \
            .format("kafka") \
            .option("subscribe", "reviews-topic") \
            .load()

        # Parse JSON payload from Kafka records to create a structured DataFrame with review fields
        df_parsed = (df_reviews.selectExpr(
            'to_json_array_values(value, "$").getItem(0).cast(\'string\') as product_id', 
            'to_json_array_values(value, "$").getItem(1).cast(\'double\') as rating', 
            'to_json_array_values(value, "$").getItem(2).cast(\'string\') as headline',
            'to_json_array_values(value, "$").getItem(3).cast(\'int\') as helpful_votes'
        ).withColumnRenamed('product_id', 'product_id'). \
                   withColumnRenamed('rating', 'rating'). \
                   withColumnRenamed('headline', 'headline'). \
                   withColumnRenamed('helpful_votes', 'helpful_vote_count'))

    except Exception as e:
        # Fallback for local testing or if Kafka schema differs slightly; 
        # In a real environment, ensure the JSON structure matches expectations.
        print(f"Error parsing Kafka data: {e}")
        sys.exit(1)

    # Filter reviews with more than 50 helpful votes and select required columns
    df_filtered = df_parsed.filter(df_parsed.helpful_vote_count > 50).select('product_id', 'rating', 'headline', 'helpful_vote_count')

    # Write the filtered results to Cassandra keyspace 'reviews_db' table named 'filtered_reviews_table'
    try:
        from pyspark.sql.functions import col
        
        df_filtered.writeStream \
            .format("cassandra") \
            .option("connection-string", "jdbc:cassandra://localhost:9042/reviews_db") \
            .option("keyspace", "reviews_db") \
            .option("table", "filtered_reviews_table") \
            .mode("append") \
            .start()

        # Keep the stream running indefinitely (e.g., for demonstration purposes)
        spark.streams.awaitTermination()
    except Exception as e:
        print(f"Error writing to Cassandra: {e}")
        sys.exit(1)

if __name__ == "__main__":
    main()
