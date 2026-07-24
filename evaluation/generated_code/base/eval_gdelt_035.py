from pyspark.sql import SparkSession
from datetime import date
import sys

def main():
    spark = SparkSession.builder.appName("ScienceEducationEventsPipeline").getOrCreate()

    # Read the source data (assuming a DataFrame named 'science_events' exists or needs to be read)
    # If reading from Kafka, Cassandra, etc., replace this line with appropriate reads.
    # For demonstration and compliance with "remove records", we assume input is available in spark_df.
    
    try:
        df = spark.read.parquet("input/science_events") 
    except Exception as e:
        print(f"Error reading source data: {e}")
        sys.exit(1)

    # Ensure the 'event_date' column exists and convert to date type if it's a string or timestamp
    try:
        df = df.withColumn("event_date", f.to_timestamp(col("event_date"))).dropna(subset=["event_date"])
    except Exception as e:
        print(f"Error processing event_date conversion: {e}")
        sys.exit(1)

    # Filter out records with invalid dates (nulls, past dates if strictly required, or malformed strings handled by to_timestamp returning null)
    # Assuming 'invalid' means NULL after parsing or explicitly missing. 
    # If business logic requires removing future dates as well, uncomment the line below:
    # df = df.filter(~f.col("event_date").isAfter(date.today()))

    valid_events_df = df.filter(f.col("event_date").isNull() == False)

    # Write to Parquet
    output_path = "output/science_events_clean.parquet"
    
    try:
        valid_events_df.write.mode("overwrite").parquet(output_path)
        print(f"Successfully wrote {valid_events_df.count()} records to {output_path}")
    except Exception as e:
        print(f"Error writing to Parquet: {e}")
        sys.exit(1)

if __name__ == "__main__":
    main()
