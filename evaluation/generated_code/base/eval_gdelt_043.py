from pyspark.sql import SparkSession
import cassandra.cluster
import time

def create_cassandra_keyspace_and_tables():
    """Create the 'health_events' keyspace and tables if they don't exist."""
    cluster = cassandra.cluster.Cluster()
    
    # Connect to Cassandra (adjust connection string as needed)
    try:
        session = cluster.connect("keyspaces")
        
        with session.execute("""
            CREATE KEYSPACE IF NOT EXISTS health_events 
            WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}
            AND durable_writes = True;
        """):
            pass
        
    except Exception as e:
        print(f"Error creating keyspace or tables: {e}")

def create_health_event_schema(session):
    """Create the health_events table schema."""
    
    with session.execute("""
        CREATE TABLE IF NOT EXISTS health_events (
            event_id UUID PRIMARY KEY,
            date DATE,
            location TEXT,
            country TEXT,
            source_url TEXT
        ) WITH CLUSTERING BY (event_id) AND PERIOD TTL 365;
    """):
        pass

def load_health_data_into_cassandra(spark_session):
    """Load health-related events from a DataFrame into Cassandra."""
    
    # Assuming we have a DataFrame with columns: event_id, date, location, country, source_url
    # In a real scenario, this data would come from Kafka or another source
    
    df = spark_session.createDataFrame(
        [
            ("550e8400-e29b-41d4-a716-446655440001", "2023-10-01", "New York, USA", "USA", "https://example.com/event1"),
            ("550e8400-e29b-41d4-a716-446655440002", "2023-10-02", "London, UK", "UK", "https://example.com/event2"),
            ("550e8400-e29b-41d4-a716-446655440003", "2023-10-03", "Tokyo, Japan", "Japan", "https://example.com/event3"),
        ],
        ["event_id", "date", "location", "country", "source_url"]
    )

    # Write to Cassandra using Spark's JDBC connector or direct CQL execution via DataFrameWriter
    df.write \
      .format("cassandra") \
      .option("keyspace", "health_events") \
      .option("table", "health_events") \
      .mode("append") \
      .save()

def main():
    # Initialize Spark Session
    spark = SparkSession.builder.appName("HealthEventsPipeline").getOrCreate()

    # Create Cassandra Keyspace and Tables
    create_cassandra_keyspace_and_tables()
    
    try:
        session = cassandra.cluster.Cluster().connect("keyspaces")
        
        with session.execute("""
            CREATE TABLE IF NOT EXISTS health_events (
                event_id UUID PRIMARY KEY,
                date DATE,
                location TEXT,
                country TEXT,
                source_url TEXT
            ) WITH CLUSTERING BY (event_id) AND PERIOD TTL 365;
        """):
            pass
        
    except Exception as e:
        print(f"Error creating keyspace or tables: {e}")

    # Load data into Cassandra
    load_health_data_into_cassandra(spark)

if __name__ == "__main__":
    main()
