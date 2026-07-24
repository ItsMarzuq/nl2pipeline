from pyspark.sql import SparkSession
import cassandra.cluster
from datetime import timedelta

# Initialize Spark Session with default configuration (adjust as needed)
spark = SparkSession.builder \
    .appName("BusinessEventToneAnalysis") \
    .getOrCreate()

# Define the Kafka topic and Cassandra keyspace/table based on metadata context
KAFKA_TOPIC = "business_events_stream"
CASSANDRA_KEYSPACE = "analytics_db"
SUMMARY_TABLE_NAME = "event_tone_summary"

def get_cassandra_connection():
    """Establishes a connection to Cassandra."""
    cluster = cassandra.cluster.Cluster(
        contact_points=["127.0.0.1"],  # Replace with actual Cassandra host
        port=9042,
        keyspace=CASSANDRA_KEYSPACE,
        credentials={"username": "default", "password": ""}
    )
    
    session = cluster.connect()
    return session

def create_summary_table_if_not_exists(session):
    """Creates the summary table if it doesn't exist."""
    try:
        # Check if table exists (simplified check)
        result = session.execute(f"DESCRIBE TABLE {CASSANDRA_KEYSPACE}.{SUMMARY_TABLE_NAME}")
        return False  # Table does not exist yet
    except Exception as e:
        if "Table doesn't exist" in str(e):
            create_table_sql = f"""
                CREATE TABLE IF NOT EXISTS {CASSANDRA_KEYSPACE}.event_tone_summary (
                    country TEXT,
                    avg_tone DOUBLE,
                    event_count INT,
                    PRIMARY KEY ((country))
                ) WITH CLUSTERING BY (avg_tone) AND BLOCKSIZE=128;
            """
            session.execute(create_table_sql)
            return True  # Table created or existed before
        else:
            raise e

def load_and_transform_data(spark):
    """Loads data from Kafka, filters for business events, and calculates aggregates."""
    
    try:
        df = spark.readStream \
            .format("kafka") \
            .option("subscribe", KAFKA_TOPIC) \
            .load()
        
        # Parse JSON payload assuming the value column contains a JSON string with 'event_type', 'tone_score', and 'country' fields.
        df = df.selectExpr(
            "to_json(value).get('event_type') as event_type", 
            "to_json(value).get('tone_score').toDouble() as tone_score", 
            "to_json(value).get('country') as country"
        )

        # Filter for business-related events (assuming 'business' is the target category)
        df_business = df.filter(df.event_type == "business")

        # Group by country and calculate average tone and event count
        summary_df = df_business.groupBy("country").agg(
            avg(tone_score).alias("avg_tone"), 
            count("*").alias("event_count")
        )

    except Exception as e:
        spark.stop()
        raise RuntimeError(f"Error processing Kafka data: {e}") from e
    
    return summary_df, df_business.count().collect()[0][0]  # Return total event count for logging if needed

def write_to_cassandra(spark_session):
    """Writes the aggregated results to Cassandra."""
    
    try:
        session = spark_session
        
        create_summary_table_if_not_exists(session)
        
        # Prepare CQL insert statements dynamically based on rows in summary_df
        cql_inserts = []
        for row in summary_df.collect():
            country_val = str(row.country) if row.country else "UNKNOWN"
            avg_tone_val = float(row.avg_tone) if row.avg_tone is not None else 0.0
            event_count_val = int(row.event_count) if row.event_count is not None else 0
            
            cql_inserts.append(
                f"""INSERT INTO {CASSANDRA_KEYSPACE}.event_tone_summary 
                   (country, avg_tone, event_count) VALUES ({country_val}, {avg_tone_val}, {event_count_val})""";
            )

        if not cql_inserts:
            print("No data to insert.")
            return
        
        session.execute("; ".join(cql_inserts))  # Execute multiple statements separated by semicolons in Cassandra driver
        
    except Exception as e:
        raise RuntimeError(f"Error writing to Cassandra: {e}") from e

def main():
    try:
        spark_session = get_cassandra_connection()
        
        summary_df, total_events_count = load_and_transform_data(spark)
        
        write_to_cassandra(spark_session)
        
        print(f"Summary written successfully. Total business events processed: {total_events_count}")

    except Exception as e:
        spark.stop()
        raise RuntimeError(f"Pipeline failed with error: {e}") from e
    
    finally:
        # Ensure Spark session is stopped to release resources
        if 'spark' in locals():
            try:
                spark.stop()
            except:
                pass

if __name__ == "__main__":
    main()
