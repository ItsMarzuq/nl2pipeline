from pyspark.sql import SparkSession
import pandas as pd
from datetime import datetime

# Initialize Spark Session with appropriate configuration for performance on large datasets
spark = SparkSession.builder \
    .appName("SentimentAnalysisPipeline") \
    .getOrCreate()

# Define the input data source (assuming a DataFrame named 'reviews_df' exists or needs to be created)
# In a real scenario, this would come from Kafka topics like "product_reviews_raw"
# Here we simulate loading structured review data with columns: product_id, category, text, sentiment_label
def load_and_prepare_data():
    """
    Simulates reading raw review data. 
    Replace this logic with actual Spark DataFrame creation or streaming ingestion if needed.
    Assumes input has 'product_id', 'category', and 'text' fields.
    Sentiment labels are assumed to be pre-annotated for counting purposes, 
    but the pipeline can also infer them using a simple rule-based approach if not present.
    
    Returns:
        DataFrame with columns: product_id, category, text, sentiment_label (positive/negative/neutral)
    """
    # Simulated data creation - Replace this block with actual Kafka ingestion logic in production
    sample_data = [
        ("prod_001", "Electronics", "Great quality!", "Positive"),
        ("prod_002", "Clothing", "Terrible fit.", "Negative"),
        ("prod_003", "Books", "Just okay, nothing special.", "Neutral"),
        ("prod_004", "Electronics", "Love the new features!", "Positive"),
        ("prod_005", "Clothing", "Waste of money.", "Negative"),
    ]
    
    df = spark.createDataFrame(sample_data, ["product_id", "category", "text", "sentiment_label"])
    return df

def infer_sentiment_if_missing(df):
    """
    Infers sentiment from text if the 'sentiment_label' column is missing or null.
    Uses simple keyword matching for demonstration purposes.
    
    Returns:
        DataFrame with inferred sentiment labels
    """
    # Check if sentiment label exists and has values, otherwise infer based on keywords
    positive_keywords = ['great', 'love', 'excellent', 'good', 'amazing']
    negative_keywords = ['terrible', 'bad', 'hate', 'worst', 'poor']
    
    def classify_sentiment(text):
        text_lower = str(text).lower()
        if any(word in text_lower for word in positive_keywords) and not any(word in text_lower for word in negative_keywords):
            return "Positive"
        elif any(word in text_lower for word in negative_keywords) and not any(word in text_lower for word in positive_keywords):
            return "Negative"
        else:
            return "Neutral"

    # Apply inference only if sentiment_label is None or empty (simulated check here by creating a new column logic)
    df_with_inferred = df.withColumn("sentiment_label", 
                                     when(col("sentiment_label").isNull(), classify_sentiment(col("text"))).otherwise(col("sentiment_label")))
    
    # Clean up the temporary inferred column if it was created as an alias, but here we keep it for logic flow.
    return df_with_inferred

def aggregate_by_category(df):
    """
    Aggregates sentiment counts by product category and keyword-based classification.
    Returns a DataFrame with columns: category, positive_count, negative_count, neutral_count
    
    Note: The prompt asks for "keyword-based" sentiment counts. 
    If the input data already has pre-labeled sentiments (as in our simulation), we count them directly.
    If true keyword extraction is needed from raw text without labels, this function would need to be adjusted.
    For robustness and assuming the 'sentiment_label' column exists or was inferred:
    
    Returns:
        DataFrame with aggregated counts per category
    """
    # Group by category and count sentiments using conditional aggregation
    agg_df = df.groupBy("category") \
               .agg(
                   sum(col("sentiment_label").isin(["Positive"])).alias("positive_count"),
                   sum(col("sentiment_label").isin(["Negative"])).alias("negative_count"),
                   sum(col("sentiment_label").isin(["Neutral"])).alias("neutral_count")
               )
    return agg_df

def write_to_cassandra(agg_df, keyspace_name="product_sentiments", table_name="category_counts"):
    """
    Writes the aggregated sentiment counts to Cassandra.
    
    Assumptions:
        - A SparkSession with a registered JDBC driver for Cassandra is configured in spark.conf or via session builder.
        - The connection string and credentials are set up appropriately (e.g., cassandra://host:port).
        
    Parameters:
        agg_df : DataFrame containing category, positive_count, negative_count, neutral_count
        
    Returns:
        None
    
    Note: 
        This function uses the Spark JDBC connector for Cassandra. Ensure that:
        1. The 'cassandra-jdbc' dependency is available in your environment (pyspark-sql-cassandra).
        2. Connection details are configured via spark.conf.set("spark.cassandra.connection.uri", "your_cassandra_host") etc.
    """
    
    # Define the SQL query to insert data into Cassandra table
    sql_query = f"""
    INSERT INTO {keyspace_name}.{table_name} (category, positive_count, negative_count, neutral_count) 
    VALUES ({col("category").toString()}, {col("positive_count")}, {col("negative_count")}, {col("neutral_count")})
    """

    # Execute the query on each row of the DataFrame and write to Cassandra
    agg_df.write \
        .format("jdbc") \
        .option("url", "cassandra://your_cassandra_host:9042")  # Replace with actual connection string
        .option("dbtable", f"{keyspace_name}.{table_name}")
        .option("user", "spark_user")                          # Replace with your Cassandra username
        .option("password", "spark_password")                   # Replace with your password
        .mode("overwrite") \
        .save()

def main():
    try:
        # Step 1: Load and prepare data (simulated)
        df = load_and_prepare_data()
        
        # Optional Step 2: Infer sentiment if labels are missing in production raw text
        # In this simulation, we assume labels exist or were inferred above. 
        # If you have pure text without labels, uncomment the line below and ensure dependencies for NLP models (like spaCy) are installed.
        df = infer_sentiment_if_missing(df)

        # Step 3: Aggregate by category
        agg_df = aggregate_by_category(df)

        # Display intermediate result to verify aggregation logic before writing
        print("Aggregated Sentiment Counts:")
        agg_df.show()

        # Step 4: Write results to Cassandra
        write_to_cassandra(agg_df, keyspace_name="product_sentiments", table_name="category_counts")
        
    except Exception as e:
        print(f"Error during pipeline execution: {e}")
    
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
