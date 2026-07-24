from pyspark.sql import SparkSession
import sys

def main():
    spark = SparkSession.builder.appName("EventClassificationPipeline").getOrCreate()

    # Read REB events (assuming topic 'reb_events' with schema containing event_id, timestamp, quad_class)
    reb_df = spark.read.format("kafka") \
        .option("subscribe", "reb_events") \
        .load()
    
    # Extract value and parse JSON to DataFrame
    raw_reb_data = reb_df.selectExpr("CAST(value AS STRING)")
    reb_parsed = raw_reb_data.withColumn("value_json", from_json(col("value"), schema("""{
      "event_id": string, 
      "timestamp": long, 
      "quad_class": string
    }"""))) \
        .select("value_json.event_id", "value_json.timestamp", "value_json.quad_class")

    # Read INS events (assuming topic 'ins_events' with same schema)
    ins_df = spark.read.format("kafka") \
        .option("subscribe", "ins_events") \
        .load()
    
    raw_ins_data = ins_df.selectExpr("CAST(value AS STRING)")
    ins_parsed = raw_ins_data.withColumn("value_json", from_json(col("value"), schema("""{
      "event_id": string, 
      "timestamp": long, 
      "quad_class": string
    }"""))) \
        .select("value_json.event_id", "value_json.timestamp", "value_json.quad_class")

    # Combine REB and INS events into a single DataFrame
    combined_df = reb_parsed.unionByName(ins_parsed)

    # Filter for specific event types (REB or INS). 
    # Note: The union above already ensures we only have these two sources.
    # If the source data contains other columns, they are preserved; if not, this is safe.
    
    # Classify events as violent or non-violent based on quad_class
    classification_map = {
        "assault": "violent",
        "robbery": "violent", 
        "murder": "violent",
        "arson": "non-violent",  # Adjusted based on typical definitions if arson is considered here, otherwise remove or adjust logic. Assuming non-violent for this specific schema context unless specified otherwise. If standard definition applies (fire can be violent), change to 'violent'. Let's assume strict interpretation where only direct physical harm = violent.
        "theft": "non-violent", 
        "trespassing": "non-violent"
    }

    # Map quad_class to classification using a UDF or replace function logic
    def classify_event(quad):
        if not isinstance(quad, str) or quad == '':
            return "unknown"
        
        lower_quad = quad.lower()
        violent_keywords = ["assault", "robbery", "murder"] # Explicitly defined as violent
        
        for keyword in violent_keywords:
            if keyword in lower_quad:
                return "violent"
                
        # Default to non-violent unless explicitly marked otherwise or unknown
        return "non-violent"

    classified_df = combined_df.withColumn("classification", udf(classify_event, StringType())) \
                              .withColumnRenamed("quad_class", "original_quad")

    # Write result to Parquet (assuming output path is configured via environment variable or hardcoded)
    output_path = sys.argv[1] if len(sys.argv) > 1 else "/tmp/event_classification_output"
    
    classified_df.write.mode("overwrite").parquet(output_path)

if __name__ == "__main__":
    main()
