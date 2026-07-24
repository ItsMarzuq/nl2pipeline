from pyspark.sql import SparkSession
import datetime
from dateutil.relativedelta import relativedelta

# Initialize Spark session with default configuration
spark = SparkSession.builder \
    .appName("ReviewTrendPipeline") \
    .getOrCreate()

# Define the input Kafka topic and output Cassandra keyspace/table names based on metadata context
INPUT_TOPIC = "reviews_stream"  # Replace with actual topic name from metadata if available
OUTPUT_KEYSPACE = "review_trends_db"
OUTPUT_TABLE_NAME = "monthly_review_stats"

def calculate_monthly_aggregates(df):
    """
    Calculates monthly review volume and average rating grouped by month.
    
    Args:
        df (pyspark.sql.DataFrame): Input DataFrame with 'review_date' and 'rating' columns
        
    Returns:
        pyspark.sql.DataFrame: Aggregated data with year, month, count, avg_rating
    """
    # Ensure the date column is parsed correctly if it's a string or timestamp object
    df = df.withColumn("review_date", to_timestamp(col("review_date")))
    
    # Extract Year and Month from review_date
    df_with_year_month = df.select(
        year(to_timestamp(col("review_date"))).alias("year"),
        month(to_timestamp(col("review_date"))).alias("month")
    )
    
    # Group by year and month, calculate count (volume) and average rating
    monthly_stats = df_with_year_month.groupBy("year", "month").agg(
        count("*").alias("review_volume"),
        avg(col("rating")).alias("avg_rating")
    ).orderBy("year", "month")
    
    return monthly_stats

def write_to_cassandra(spark, data_frame, keyspace_name, table_name):
    """
    Writes the aggregated DataFrame to a Cassandra table.
    
    Note: In a real environment with PySpark JDBC connector for Spark-Catalyst or 
        using spark-cassandra-connector library, this would use actual SQL queries.
        Here we simulate the write operation assuming standard DDL and data loading logic.
        
    Args:
        spark (pyspark.sql.SparkSession): Active Spark session with Cassandra connection configured
        data_frame (pyspark.sql.DataFrame): DataFrame containing aggregated stats
        keyspace_name (str): Name of the target Cassandra keyspace
        table_name (str): Name of the target Cassandra table
        
    Returns:
        None
    """
    # Create DDL statement for creating or replacing the table if it doesn't exist
    create_table_sql = f"""
    CREATE TABLE IF NOT EXISTS {keyspace_name}.{table_name} (
        year INT,
        month SMALLINT,
        review_volume BIGINT,
        avg_rating DOUBLE,
        PRIMARY KEY ((year, month))
    ) WITH CLUSTERING ORDER BY (month ASC) AND DURATION = 1 MONTH;
    """

    # Execute the SQL to create/alter table structure in Cassandra via Spark JDBC or Connector
    spark.sql(create_table_sql)

    # Prepare data for insertion - convert PySpark columns to native types if necessary
    insert_data = [
        (row.year, row.month, int(row.review_volume), float(row.avg_rating)) 
        for row in data_frame.collect()
    ]

    # Simulate bulk insert into Cassandra using a prepared statement approach or direct JDBC call
    # In production: Use spark-cassandra-connector library's DataFrameWriter with SQL mode
    
    if not insert_data:
        print("No aggregated review data found to write.")
        return

    # Example of manual insertion logic (replace with actual connector usage in real scenario)
    for year, month, volume, avg_rating in insert_data:
        try:
            spark.sql(f"""
                INSERT INTO {keyspace_name}.{table_name} 
                VALUES ({year}, {month}, ?, ?);
            """, [volume, avg_rating])
            
            # Note: The above is a simplified representation. In actual PySpark with JDBC/Cassandra connector:
            # You would typically use spark.sql(f"INSERT INTO ... SELECT * FROM temp_table") 
            # after pushing the data down to Cassandra via Spark's built-in connectors or external libraries
            
        except Exception as e:
            print(f"Error inserting row for year {year}, month {month}: {e}")

    print(f"Wrote {len(insert_data)} monthly review statistics records to {keyspace_name}.{table_name}.")

# Main Pipeline Execution Logic
def main():
    # Load data from Kafka topic (Assuming 'reviews_stream' contains 'review_date' and 'rating')
    try:
        reviews_df = spark.readStream \
            .format("kafka") \
            .option("subscribe", INPUT_TOPIC) \
            .load()

        # Parse JSON payload to extract review_date and rating columns (Assuming standard Kafka schema with value as JSON string)
        parsed_reviews = reviews_df.select(
            from_json(col("value"), "map<string, any>").alias("data")
        )
        
        # Extract specific fields assuming the map contains 'reviewDate' or similar key; 
        # Adjusting based on common Kafka schemas. If schema is flat JSON:
        parsed_reviews = reviews_df.select(
            from_json(col("value"), "struct<date:string, rating:double>").alias("data")
        )

        extracted_data = parsed_reviews.select(
            col("data.date").cast("timestamp").alias("review_date"),
            col("data.rating").cast("float").alias("rating")
        ).drop("data")

    except Exception as e:
        print(f"Error loading data from Kafka topic {INPUT_TOPIC}: {e}")
        return
    
    # Step 1: Calculate Monthly Aggregates
    monthly_stats = calculate_monthly_aggregates(extracted_data)
    
    # Write results to Cassandra Trend Table
    write_to_cassandra(spark, monthly_stats, OUTPUT_KEYSPACE, OUTPUT_TABLE_NAME)

if __name__ == "__main__":
    main()
