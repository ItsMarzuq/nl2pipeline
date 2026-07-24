from pyspark.sql import SparkSession
import pandas as pd
from datetime import datetime, timedelta
# Assuming kafka-python is available for reading from Kafka topics
try:
    from kafka import KafkaConsumer
except ImportError:
    print("kafka-python not found. Please install it with 'pip install kafka-python'")

def create_spark_session():
    spark = SparkSession.builder \
        .appName("WeeklyTrendPipeline") \
        .getOrCreate()
    return spark

def read_from_kafka(spark, topic_name):
    """Reads data from a Kafka topic."""
    try:
        consumer_config = {
            'bootstrap.servers': 'localhost:9092', # Replace with your broker address
            'group.id': 'weekly-trend-group'
        }
        
        kafka_consumer = KafkaConsumer(topic_name, value_deserializer=lambda x: json.loads(x.decode('utf-8')), **consumer_config)
        
        data_generator = []
        for message in kafka_consumer:
            try:
                record_value = message.value # Assuming the topic contains JSON strings directly or structured records
                if isinstance(record_value, str):
                    import json
                    record_data = json.loads(record_value)
                else:
                    record_data = record_value
                
                data_generator.append({
                    'timestamp': datetime.fromisoformat(record_data['event_timestamp']), # Adjust based on actual schema
                    'business_event_id': record_data.get('id', ''), 
                    'tone_score': float(record_data.get('sentiment_tone', 0)), # Assuming sentiment score exists
                })
            except Exception as e:
                print(f"Error processing message {message.value}: {e}")
                
        return spark.createDataFrame(data_generator)

    except Exception as e:
        raise RuntimeError(f"Failed to read from Kafka topic '{topic_name}': {str(e)}")

def calculate_weekly_metrics(spark_df):
    """Calculates weekly volume, average tone, and WoW change."""
    
    # Ensure timestamp is parsed correctly if it's a string in the dataframe
    spark_df = spark_df.withColumn("timestamp", F.to_timestamp(F.col("timestamp")))
    
    # Define date partition column for grouping by week (YYYY-Www) or just YYYY-MM-DDWw format logic
    # Using standard ISO 8601 week calculation approach via window function or custom UDF if needed, 
    # but Spark's built-in functions can help. Let's assume we group by a calculated 'week_start' date.
    
    from pyspark.sql.functions import to_date, floor, lit
    
    # Create a column representing the start of the week (Monday) for grouping
    spark_df = spark_df.withColumn("date", F.to_date(F.col("timestamp")))
    spark_df = spark_df.withColumn("week_start", F.date_trunc('W', F.col("date")) + lit(1)) # Adjust logic based on specific calendar requirements
    
    # Group by week and calculate metrics
    weekly_stats = (spark_df.groupBy("week_start") \
        .agg(\
            F.count("*").alias("weekly_volume"), 
            F.avg(F.col("tone_score")).alias("avg_tone"))\
        .orderBy("week_start"))

    # Calculate Week-over-Week percentage change using a window function
    weekly_stats = (weekly_stats.withColumn(
        "prev_week_avg",
        F.lag("avg_tone").over(Window.orderBy("week_start"))
    ).withColumn(
        "wow_percentage_change",
        F.when(F.col("prev_week_avg") != 0, 
              ((F.col("avg_tone") - F.col("prev_week_avg")) / F.col("prev_week_avg")).cast('double') * 100.0) \
         .otherwise(0.0))\
    )

    return weekly_stats

def persist_to_cassandra(spark, df):
    """Persists the trend data to Cassandra."""
    
    # Note: PySpark does not have a built-in direct API for writing directly to Cassandra tables 
    # without using an external connector like 'cassandra-python' or specific Spark extensions.
    # We will use pandas integration via spark.pandas() if available, or assume the environment has 
    # a custom connector registered (e.g., pyspark-cassandra-connector). 
    
    # Fallback to standard approach: Convert DataFrame to Pandas and write using cassandra-driver directly within Python logic
    # This is often more robust for complex Cassandra operations than pure PySpark SQL in some setups.
    
    try:
        import pandas as pd
        
        df_pandas = df.toPandas()
        
        # Define the keyspace and table name based on typical naming conventions or provided metadata if available
        # Assuming 'business_events' is the tableschema keyspace/table combo from context
        keyspace_name = "analytics" 
        table_name = "weekly_trends" 
        
        import cassandra.cluster as cc
        
        cluster = cc.Cluster()
        session = cluster.connect("localhost", port=9042) # Replace with your Cassandra contact points
        
        query_template = f"""
            INSERT INTO {table_name} (week_start, weekly_volume, avg_tone, wow_percentage_change, event_timestamp_sample) 
            VALUES (%s, %d, %.6f, %.6f, '%s')
            ON CLUSTER;
        """

        for row in df_pandas.itertuples():
            # Prepare parameters based on the schema columns: week_start (date), weekly_volume (int/long), avg_tone (float), wow_percentage_change (double)
            params = [row.week_start, int(row.weekly_volume), float(row.avg_tone), float(row.wow_percentage_change)]
            
            if hasattr(row, 'event_timestamp_sample'): # Assuming we store a sample timestamp or the latest one for context
                try:
                    ts_str = row.event_timestamp_sample.strftime('%Y-%m-%dT%H:%M:%S') 
                    params.append(ts_str)
                except AttributeError:
                    pass
            
            session.execute(query_template, *params)

        print(f"Data successfully persisted to {table_name} in keyspace '{keyspace_name}'.")
        
    except ImportError as e:
        raise RuntimeError("cassandra-driver not found. Please install it with 'pip install cassandra-driver' or ensure PySpark Cassandra connector is configured.")
    except Exception as e:
        print(f"Error persisting to Cassandra: {str(e)}")

if __name__ == "__main__":
    # Configuration placeholders - Replace these values based on your environment metadata
    TOPIC_NAME = "raw_business_events_stream" 
    KEYSPACE_NAME = "analytics" 
    
    spark = create_spark_session()
    
    try:
        print("Reading from Kafka...")
        raw_df = read_from_kafka(spark, TOPIC_NAME)
        
        print("Calculating weekly metrics...")
        trend_df = calculate_weekly_metrics(raw_df)
        
        # Ensure the dataframe has a primary key for Cassandra (e.g., week_start + id if needed, or just use composite)
        # For simplicity in this script, we assume unique insertion per row based on timestamp logic
        
        print("Persisting to Cassandra...")
        persist_to_cassandra(spark, trend_df)

    finally:
        spark.stop()
