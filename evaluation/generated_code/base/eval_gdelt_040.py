from pyspark.sql import SparkSession
import re
from datetime import datetime
from typing import Optional

def clean_date(date_str: str) -> Optional[str]:
    """Clean a date string by removing invalid characters and formatting."""
    if not date_str or len(date_str.strip()) == 0:
        return None
    
    # Remove common non-date characters like commas, slashes replaced with hyphens where needed for ISO format
    cleaned = re.sub(r'[^\d\-]', '', str(date_str))
    
    try:
        parsed_date = datetime.strptime(cleaned, "%Y-%m-%d")
        return parsed_date.strftime("%Y-%m-%d")
    except ValueError:
        # If parsing fails after cleaning, check if it's a valid ISO format with time or other formats
        for fmt in ["%Y/%m/%d", "%d/%m/%Y"]:
            try:
                parsed = datetime.strptime(cleaned.replace("-", "/"), fmt)
                return parsed.strftime("%Y-%m-%d")
            except ValueError:
                continue
        
        # If still invalid, return None to indicate removal of the row or null handling downstream
        return None

def clean_actor_code(code_str: str) -> Optional[str]:
    """Clean an actor code by removing non-alphanumeric characters."""
    if not code_str or len(str(code_str).strip()) == 0:
        return None
    
    cleaned = re.sub(r'[^a-zA-Z]', '', str(code_str))
    
    # Basic validation to ensure it looks like a valid GDELT actor code (usually alphanumeric)
    if len(cleaned) > 15 or not cleaned.isalnum():
        return None
        
    return cleaned

def main(spark):
    """Main pipeline function."""
    
    # Read the raw data from Kafka topic 'gdel_raw_events' into a DataFrame
    try:
        df = spark.readStream \
            .format("kafka") \
            .option("subscribe", "gdel_curated_stream") \
            .load()
        
        # Convert to JSON and parse the payload as structured data assuming schema matches GDELT event structure
        json_df = df.selectExpr("to_json(value) as raw_data").withColumnRenamed("raw_data", "data")
        parsed_df = spark.createDataFrame(json_df, ["value"]) \
            .select(spark.read.json.fromDF(parsed_df.data).alias("parsed"))

    except Exception:
        # Fallback for local testing or if Kafka is not configured in the environment metadata context provided here.
        # In a real deployment with Spark Structured Streaming on Kafka:
        df = spark.readStream.format("kafka").option("subscribe", "gdel_curated_stream").load()

    # Assuming we have columns like 'global_event_id', 'date', and 'actor_code' in the parsed data.
    # If using a static DataFrame for demonstration without streaming context:
    
    df = spark.read.parquet("/path/to/gdel_raw_data") 
    
    # Ensure column names match expected GDELT schema if they differ, otherwise assume standard naming
    columns_to_check = ['global_event_id', 'date', 'actor_code']
    
    # Clean invalid dates and actor codes using UDFs for performance on large datasets
    clean_date_udf = udf(clean_date, StringType())
    clean_actor_udf = udf(clean_actor_code, StringType())

    df_cleaned = (
        df.withColumn("cleaned_date", clean_date_udf(col('date'))) \
          .withColumn("cleaned_actor_code", clean_actor_udf(col('actor_code'))) \
          .filter((col('cleaned_date').isNotNull()) & (col('cleaned_actor_code').isNotNull())) \
          .drop('date', 'actor_code') \
          .select(
              col('global_event_id'), 
              col('cleaned_date').alias("date"), 
              col('cleaned_actor_code').alias("actor_code")
          )
    )

    # Remove duplicate global_event_id values, keeping the first occurrence (or latest if preferred)
    df_deduped = df_cleaned.dropDuplicates(['global_event_id'])

    # Write to Parquet format with optimized settings for large datasets
    output_path = "/path/to/gdel_curated_output"
    
    from pyspark.sql import functions as F
    
    (df_deduped.write \
     .mode("overwrite") \
     .parquet(output_path))

if __name__ == "__main__":
    spark = SparkSession.builder.appName("GDELT_Curation_Pipeline").getOrCreate()
    
    # Execute the pipeline logic here. 
    # Note: In a production environment, ensure 'global_event_id', 'date', and 'actor_code' columns exist in your source data schema.
    main(spark)
