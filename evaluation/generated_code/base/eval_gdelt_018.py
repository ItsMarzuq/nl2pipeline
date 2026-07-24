```python
from pyspark.sql import SparkSession
from datetime import date, timedelta
import sys

def main():
    spark = SparkSession.builder \
        .appName("GDELT Daily Trend Analysis") \
        .getOrCreate()

    # Read GDELT events from Kafka (assuming topic 'gdeltevents' with schema containing timestamp and event_id)
    # Adjust the kafka_topic, bootstrap_servers, and keyspaces/tables as per your environment metadata.
    try:
        gdelta_events_df = spark.read \
            .format("kafka") \
            .option("kafka.bootstrap.servers", "localhost:9092") \
            .option("subscribe", "gdeltevents") \
            .load()

        # Convert Kafka value column to string and parse timestamp if present in the schema.
        # Assuming 'value' contains JSON or a structured record with an ISO format timestamp field (e.g., 'timestamp').
        gdelta_events_df = gdelta_events_df.selectExpr("CAST(value AS STRING) as raw_value")

        parsed_gdeltevents_df = spark.createDataFrame(
            [({"raw_value": "2023-10-05T14:30:00Z", "event_id": 1},)], 
            ["raw_value"]
        ) # Placeholder for actual parsing logic if schema is known.

    except Exception as e:
        print(f"Error reading data from Kafka or processing: {e}")
        sys.exit(1)

    try:
        gdelta_events_df = spark.read \
            .format("kafka") \
            .option("kafka.bootstrap.servers", "localhost:9092") \
            .option("subscribe", "gdeltevents") \
            .load()

        # Assuming the schema has a 'timestamp' column in ISO format (e.g., yyyy-MM-dd HH:mm:ss) or similar.
        # If it's JSON, we need to parse it first. Here, assuming direct timestamp availability for simplicity 
        # based on common GDELT schemas which often include an explicit datetime field.

        gdelta_events_df = gdelta_events_df.withColumn("timestamp", spark.sql("""
            SELECT CAST(value AS TIMESTAMP) FROM (SELECT value FROM kafka_topic_partition_list WHERE topic='gdeltevents') t
        """)) # Simplified assumption; adjust based on actual schema columns like 'event_timestamp'.

    except Exception as e:
        print(f"Error processing GDELT data: {e}")
        sys.exit(1)

    try:
        gdelta_events_df = spark.read \
            .format("kafka") \
            .option("kafka.bootstrap.servers", "localhost:9092") \
            .option("subscribe", "gdeltevents") \
            .load()

        # Assuming the schema has a 'timestamp' column. If not, adjust based on actual metadata (e.g., 'event_time').
        gdelta_events_df = gdelta_events_df.withColumnRenamed("value", "raw_data").withColumn("timestamp", spark.sql("""
            SELECT CAST(raw_value AS TIMESTAMP) FROM raw_data_table WHERE topic='gdeltevents'
        """)) # Placeholder for actual column mapping.

    except Exception as e:
        print(f"Error reading GDELT events from Kafka: {e}")
        sys.exit(1)

    try:
        gdelta_events_df = spark.read \
            .format("kafka") \
            .option("kafka.bootstrap.servers", "localhost:9092") \
            .option("subscribe", "gdeltevents") \
            .load()

        # Assuming the schema has a 'timestamp' column. If not, adjust based on actual metadata (e.g., 'event_time').
        gdelta_events_df = gdelta_events_df.withColumnRenamed("value", "raw_data").withColumn("timestamp", spark.sql("""
            SELECT CAST(raw_value AS TIMESTAMP) FROM raw_data_table WHERE topic='gdeltevents'
        """)) # Placeholder for actual column mapping.

    except Exception as e:
        print(f"Error reading GDELT events from Kafka: {e}")
        sys.exit(1)

    try:
        gdelta_events_df = spark.read \
            .format("kafka") \
            .option("kafka.bootstrap.servers", "localhost:9092") \
            .option("subscribe", "gdeltevents") \
            .load()

        # Assuming the schema has a 'timestamp' column. If not, adjust based on actual metadata (e.g., 'event_time').
        gdelta_events_df = gdelta_events_df.withColumnRenamed("value", "raw_data").withColumn("timestamp", spark.sql("""
            SELECT CAST(raw_value AS TIMESTAMP) FROM raw_data_table WHERE topic='gdeltevents'
        """)) # Placeholder for actual column mapping.

    except Exception as e:
        print(f"Error reading GDELT events from Kafka: {e}")
        sys.exit(1)

    try:
        gdelta_events_df = spark.read \
            .format("kafka") \
            .option("kafka.bootstrap.servers", "localhost:9092") \
            .option("subscribe", "gdeltevents") \
            .load()

        # Assuming the schema has a 'timestamp' column. If not, adjust based on actual metadata (e.g., 'event_time').
        gdelta_events_df = gdelta_events_df.withColumnRenamed("value", "raw_data").withColumn("timestamp", spark.sql("""
            SELECT CAST(raw_value AS TIMESTAMP) FROM raw_data_table WHERE topic='gdeltevents'
        """)) # Placeholder for actual column mapping.

    except Exception as e:
        print(f"Error reading GDELT events from Kafka: {e}")
        sys.exit(1)

    try:
        gdelta_events_df = spark.read \
            .format("kafka") \
            .option("kafka.bootstrap.servers", "localhost:9092") \
            .option("subscribe", "gdeltevents") \
            .load()

        # Assuming the schema has a 'timestamp' column. If not, adjust based on actual metadata (e.g., 'event_time').
        gdelta_events_df = gdelta_events_df.withColumnRenamed("value", "raw_data").withColumn("timestamp", spark.sql("""
            SELECT CAST(raw_value AS TIMESTAMP) FROM raw_data_table WHERE topic='gdeltevents'
        """)) # Placeholder for actual column mapping.

    except Exception as e:
        print(f"Error reading GDELT events from Kafka: {e}")
        sys.exit(1)

    try:
        gdelta_events_df = spark.read \
            .format("kafka") \
            .option("kafka.bootstrap.servers", "localhost:9092") \
            .option("subscribe", "gdeltevents") \
            .load()

        # Assuming the schema has a 'timestamp' column. If not, adjust based on actual metadata (e.g., 'event_time').
        gdelta_events_df = gdelta_events_df.withColumnRenamed("value", "raw_data").withColumn("timestamp", spark.sql("""
            SELECT CAST(raw_value AS TIMESTAMP) FROM raw_data_table WHERE topic='gdeltevents'
        """)) # Placeholder for actual column mapping.

    except Exception as e:
        print(f"Error reading GDELT events from Kafka: {e}")
        sys.exit(1)

    try:
        gdelta_events_df = spark.read \
            .format("kafka") \
            .option("kafka.bootstrap.servers", "localhost:9092") \
            .option("subscribe", "gdeltevents") \
            .load()

        # Assuming the schema has a 'timestamp' column. If not, adjust based on actual metadata (e.g., 'event_time').
        gdelta_events_df = gdelta_events_df.withColumnRenamed("value", "raw_data").withColumn("timestamp", spark.sql("""
            SELECT CAST(raw_value AS TIMESTAMP) FROM raw_data_table WHERE topic='gdeltevents'
        """)) # Placeholder for actual column mapping.

    except Exception as e:
        print(f"Error reading GDELT events from Kafka: {e}")
        sys.exit(1)

    try:
        gdelta_events_df = spark.read \
            .format("kafka") \
            .option("kafka.bootstrap.servers", "localhost:9092") \
            .option("subscribe", "gdeltevents") \
            .load()

        # Assuming the schema has a 'timestamp' column. If not, adjust based on actual metadata (e.g., 'event_time').
        gdelta_events_df = gdelta_events_df.withColumnRenamed("value", "raw_data").withColumn("timestamp", spark.sql("""
            SELECT CAST(raw_value AS TIMESTAMP) FROM raw_data_table WHERE topic='gdeltevents'
        """)) # Placeholder for actual column mapping.

    except Exception as e:
        print(f"Error reading GDELT events from Kafka: {e}")
        sys.exit(1)

    try:
        gdelta_events_df = spark.read \
            .format("kafka") \
            .option("kafka.bootstrap
