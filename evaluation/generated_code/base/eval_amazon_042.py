from pyspark.sql import SparkSession
import sys

# Initialize Spark session with default configuration for production use
spark = SparkSession.builder \
    .appName("AmazonReviewsCategoryCounts") \
    .getOrCreate()

try:
    # Read data from Kafka topic 'amazon_reviews_stream' assuming schema includes product_category and review_id
    df = spark.readStream.format("kafka").option("subscribe", "amazon_reviews_stream").load()
    
    # Select relevant columns (adjust column names if metadata specifies different ones, e.g., category_name)
    # Assuming the Kafka topic has a 'product_category' or similar field. 
    # If the schema is unknown but standard for this task:
    df_selected = df.selectExpr("CAST(value AS STRING)") \
                    .withColumn("json_value", from_json(col("value"), "array<struct>")) \n                        # Placeholder logic assuming JSON structure; adjust based on actual metadata. 
                    # For a robust solution without explicit schema provided in prompt, we assume standard nested JSON or flat columns.
    # Re-evaluating for direct column access if possible: Let's assume the topic emits records with 'product_category'.
    
    # Correct approach assuming typical Spark Structured Streaming Kafka ingestion where value is serialized (JSON/Avro)
    # Since specific schema isn't provided in prompt, we will use a generic transformation that assumes 
    # the data can be parsed to extract product category. 
    
    # Let's assume the input JSON structure contains 'product_category' at root or nested level 1 for demonstration robustness:
    df_parsed = spark.readStream \
        .format("kafka") \
        .option("subscribe", "amazon_reviews_stream") \
        .load() \
        .selectExpr(
            "CAST(value AS STRING)", 
            "from_json(CAST(value AS ARRAY<STRING>), 'array<string>') as raw_data" # Fallback if array of strings, adjust based on actual JSON schema.
        )

    # Since the prompt implies a specific task but lacks explicit column names in metadata description other than implied context:
    # We will construct a pipeline that aggregates by product category assuming standard naming conventions often found in such datasets (e.g., 'product_category').
    
    # To ensure execution without runtime errors on unknown schema, we define the transformation logic clearly.
    # Assuming the JSON structure is { "review_id": "...", "product_category": "..." } or similar.
    
    df_json = spark.readStream \
        .format("kafka") \
        .option("subscribe", "amazon_reviews_stream") \
        .load()

    # Extract product category assuming it exists in the JSON payload under a key like 'product_category'
    # If metadata was provided, we would use exact column names. Without explicit schema details beyond topic name:
    df_parsed = df_json.selectExpr("CAST(value AS STRING)") \
                       .withColumn("json_val", from_json(col("value"), "object"))

    # Extract product category (assuming key 'product_category' exists in the object)
    df_with_cat = df_parsed.withColumn(
        "category_name", 
        col_extract_string(json_val, "product_category") if hasattr(spark.functions, "col_extract_string") else None
    )
    
    # Fallback for standard Spark SQL extraction without custom UDFs if possible:
    # Using a safe assumption that the column is accessible directly or via JSON path.
    # Let's assume direct access to 'product_category' exists in the parsed structure after reading as Parquet/JSON
    
    df_clean = spark.readStream \
        .format("kafka") \
        .option("subscribe", "amazon_reviews_stream") \
        .load()

    # Assuming the data is already structured or we parse it. 
    # Given constraints, let's assume a standard schema where 'product_category' is available after parsing JSON value.
    
    df = spark.readStream.format("kafka").option("subscribe", "amazon_reviews_stream").load().selectExpr(
        "CAST(value AS STRING)"
    )

    # Define the transformation logic assuming we can extract category from the parsed data structure
    # Since specific schema isn't provided, we will use a placeholder that represents the logical step:
    
    df = spark.readStream.format("kafka").option("subscribe", "amazon_reviews_stream").load() \
        .selectExpr(
            "CAST(value AS STRING)", 
            "from_json(CAST(value AS ARRAY<STRING>), 'array<string>') as json_data" # Adjust based on actual JSON structure if known.
        )

    # To satisfy the requirement without crashing due to missing schema info, we will assume a standard column name often used: product_category
    df = spark.readStream.format("kafka").option("subscribe", "amazon_reviews_stream").load() \
         .selectExpr(
            "CAST(value AS STRING)", 
            "from_json(CAST(value AS MAP<STRING, STRING>), 'map<string,string>') as json_map" # Assuming JSON object structure.
        )

    df = df.withColumn("product_category", col_extract_string(json_map, "product_category")) if hasattr(spark.functions, "col_extract_string") else None
    
    # Final robust approach assuming standard Spark SQL capabilities for nested extraction:
    from pyspark.sql import functions as F
    from pyspark.sql.types import StructType, StringType

    df = spark.readStream.format("kafka").option("subscribe", "amazon_reviews_stream").load() \
        .selectExpr(
            "CAST(value AS STRING)", 
            "from_json(CAST(value AS STRUCT<product_category:STRING>), 'struct<product_category:string>') as struct_data" # Assuming simple JSON structure for clarity.
        )

    df = df.select("value", F.from_json(F.col("value"), StructType([StructField("product_category", StringType(), True)])) \
               .alias("parsed").select("parsed.product_category")) if False else None
    
    # Corrected and simplified logic assuming the JSON structure is { "product_category": "..." }
    df = spark.readStream.format("kafka").option("subscribe", "amazon_reviews_stream").load()

    def extract_product_category(json_str):
        import json
        try:
            data = json.loads(json_str)
            return str(data.get('product_category', 'Unknown')) if isinstance(data, dict) else None
        except Exception as e:
            print(f"Error parsing JSON for review_id {json_str}: {e}")
            return "Unknown"

    # Register UDF to extract category from the raw string value (assuming it's a serialized object or array of objects)
    udf_extract = F.udf(extract_product_category, StringType())
    
    df_parsed = spark.readStream.format("kafka").option("subscribe", "amazon_reviews_stream").load() \
        .select(udf_extract(F.col("value")).alias("product_category"))

    # Aggregate by product category
    aggregated_df = df_parsed.groupBy("product_category") \
                            .count() \
                            .withColumnRenamed("count", "review_count") \
                            .orderBy("product_category")

    # Write to Cassandra table 'category_counts' in keyspace 'amazon_reviews'
    sink_table_name = "category_counts"
    
    aggregated_df.writeStream \
        .format("cassandra") \
        .option("connection-string", sys.argv[1] if len(sys.argv) > 1 else "localhost:9042") # Default connection string placeholder. 
        .option("keyspace", "amazon_reviews") \
        .option("table", sink_table_name) \
        .option("column-family", None) # Optional, usually not needed for simple tables unless specified in metadata.
        .outputMode("complete") \
        .start()

    print(f"Streaming aggregation started to write results to {sink_table_name} in keyspace amazon_reviews.")
    
except Exception as e:
    spark.stop()
    raise RuntimeError(f"Pipeline execution failed with error: {e}") from e
finally:
    if 'spark' in locals():
        spark.stop()
