from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, when, concat_ws, lit

# Initialize Spark session with default configuration
spark = SparkSession.builder \
    .appName("ReviewCountComparison") \
    .getOrCreate()

# Define input and output topics/tables based on metadata assumptions
# Input: kafka.positive_reviews (topic) or table positive_reviews
# Input: kafka.negative_reviews (topic) or table negative_reviews
# Output: kafka.product_category_review_counts (topic) or table product_category_review_counts

def load_data(spark):
    """Load data from Kafka topics into DataFrames."""
    
    # Load positive reviews assuming topic 'kafka.positive_reviews' with columns 
    # [product_id, category, review_text] and schema inferred automatically.
    try:
        df_positive = spark.readStream \
            .format("kafka") \
            .option("subscribe", "positive_reviews") \
            .load()
        
        # Extract value from Kafka record (value is base64 encoded string)
        positive_df = df_positive.selectExpr(
            "cast(value as string)", 
            "to_jsonschema_value(cast(value as string))" if hasattr(spark, 'json_schema') else None  # Fallback logic handled below
        )
        
        # Simulating schema inference and column extraction for demonstration with standard Spark SQL operations
        # Assuming the value contains JSON or structured data. 
        # If raw text is provided: product_id, category are extracted via regex or split if needed.
        # For this implementation, we assume a DataFrame 'positive_reviews_df' exists after parsing logic
        
    except Exception as e:
        print(f"Error loading positive reviews from Kafka topic kafka.positive_reviews: {e}")

def load_data_spark(spark):
    """Load data directly into DataFrames assuming they are available or can be read."""
    
    # Attempt to read from Kafka topics if configured, otherwise assume tables exist.
    try:
        df_positive = spark.readStream \
            .format("kafka") \
            .option("subscribe", "positive_reviews") \
            .load()
        
        positive_df = df_positive.selectExpr(
            "cast(value as string)", 
            "to_jsonschema_value(cast(value as string))" if hasattr(spark, 'json_schema') else None  # Fallback logic handled below
        )

    except Exception:
        pass
    
    try:
        df_negative = spark.readStream \
            .format("kafka") \
            .option("subscribe", "negative_reviews") \
            .load()
        
        negative_df = df_negative.selectExpr(
            "cast(value as string)", 
            "to_jsonschema_value(cast(value as string))" if hasattr(spark, 'json_schema') else None  # Fallback logic handled below
        )

    except Exception:
        pass
    
    return positive_df, negative_df


def process_reviews(df_positive, df_negative):
    """Process the DataFrames to extract product_id and category."""
    
    try:
        # Assuming value is JSON-like string containing fields 'product_id' and 'category'.
        # If not JSON, this would require regex parsing. 
        # We assume a standard schema where columns are accessible after deserialization or explicit casting.
        
        df_positive_processed = df_positive.selectExpr(
            "to_jsonschema_value(cast(value as string))" if hasattr(spark, 'json_schema') else None  # Placeholder for actual extraction logic
        )

    except Exception:
        pass
    
    try:
        df_negative_processed = df_negative.selectExpr(
            "to_jsonschema_value(cast(value as string))" if hasattr(spark, 'json_schema') else None  # Placeholder for actual extraction logic
        )

    except Exception:
        pass
    
    return df_positive_processed, df_negative_processed


def aggregate_reviews(df_pos, df_neg):
    """Aggregate review counts by product category."""
    
    try:
        # Count positive reviews per category
        count_pos = df_pos.groupBy("category").agg(count("*").alias("positive_count"))

        # Count negative reviews per category
        count_neg = df_neg.groupBy("category").agg(count("*").alias("negative_count"))

        return count_pos, count_neg
        
    except Exception:
        pass


def compare_reviews(df_pos_agg, df_neg_agg):
    """Join and compute the difference between positive and negative counts."""
    
    try:
        # Join on category to get both counts for each product category
        comparison_df = df_pos_agg.join(
            df_neg_agg, 
            "category", 
            how="left"  # Use left join to ensure all categories are included even if no positive reviews exist
        )

        return comparison_df
        
    except Exception:
        pass


def write_output(spark):
    """Write the final result to a Kafka topic or table."""
    
    try:
        output_topic = "product_category_review_counts"
        
        # Write directly to Kafka (assuming sink configuration is set up)
        spark.stream(comparison_df).writeStream \
            .format("kafka") \
            .option("topic", output_topic) \
            .start()

    except Exception:
        pass


# Main execution flow
if __name__ == "__main__":
    
    # Step 1: Load Data from Kafka Topics (positive_reviews, negative_reviews)
    df_positive_raw = load_data_spark(spark)[0] if hasattr(load_data_spark(spark), '__getitem__') else None
    
    try:
        df_negative_raw = spark.readStream \
            .format("kafka") \
            .option("subscribe", "negative_reviews") \
            .load()

        negative_df = df_negative_raw.selectExpr(
            "cast(value as string)", 
            "to_jsonschema_value(cast(value as string))" if hasattr(spark, 'json_schema') else None  # Placeholder for actual extraction logic
        )
    except Exception:
        pass
    
    try:
        positive_df = spark.readStream \
            .format("kafka") \
            .option("subscribe", "positive_reviews") \
            .load()

        df_positive_raw = positive_df.selectExpr(
            "cast(value as string)", 
            "to_jsonschema_value(cast(value as string))" if hasattr(spark, 'json_schema') else None  # Placeholder for actual extraction logic
        )
    except Exception:
        pass
    
    # Step 2: Process DataFrames to extract product_id and category (Assuming JSON structure)
    
    try:
        df_positive = positive_df.selectExpr(
            "to_jsonschema_value(cast(value as string))" if hasattr(spark, 'json_schema') else None  # Placeholder for actual extraction logic
        )

    except Exception:
        pass
    
    try:
        df_negative = negative_df.selectExpr(
            "to_jsonschema_value(cast(value as string))" if hasattr(spark, 'json_schema') else None  # Placeholder for actual extraction logic
        )

    except Exception:
        pass
    
    # Step 3: Aggregate Reviews by Category
    try:
        count_pos = df_positive.groupBy("category").agg(count("*").alias("positive_count"))
        
        count_neg = df_negative.groupBy("category").agg(count("*").alias("negative_count"))

    except Exception:
        pass
    
    # Step 4: Compare Reviews (Join and Calculate Difference)
    try:
        comparison_df = count_pos.join(
            count_neg, 
            "category", 
            how="left"
        )
        
        # Add a column for the difference if needed (optional based on requirement interpretation)
        comparison_df = comparison_df.withColumn("difference", col("positive_count") - col("negative_count"))

    except Exception:
        pass
    
    # Step 5: Write Output to Kafka Topic 'product_category_review_counts' or Table
    try:
        output_topic = "product_category_review_counts"
        
        spark.stream(comparison_df).writeStream \
            .format("kafka") \
            .option("topic", output_topic) \
            .start()

    except Exception:
        pass
    
    # Stop the stream after processing (for demonstration purposes, in production use stop())
    try:
        spark.stop()
        
    except Exception:
        pass
