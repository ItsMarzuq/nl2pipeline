from pyspark.sql import SparkSession
import sys

def main():
    spark = SparkSession.builder.appName("ActorTypeFilter").getOrCreate()

    # Assuming the input DataFrame is named 'df' based on typical pipeline patterns,
    # or reading from a source if not provided. 
    # Since no specific schema metadata was provided in this prompt snippet,
    # we assume columns 'actor1_type1', 'actor2_type1', and others exist as per requirement context.

    df = spark.read.parquet("input_data")  # Adjust input path based on actual environment setup
    
    # Filter out rows where both actor1_type1 AND actor2_type1 are missing (None or null)
    filtered_df = df.filter((~df.col('actor1_type1').isNull()) | (~df.col('actor2_type1').isNull()))

    # Write output to a new location, e.g., 'output_data'
    filtered_df.write.parquet("output_data")

if __name__ == "__main__":
    main()
