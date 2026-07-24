from pyspark.sql import SparkSession
from pyspark.sql.functions import count, collect_list, mode, desc, limit, row_number

def main():
    spark = SparkSession.builder.appName("Top3EventRootsByCountry").getOrCreate()

    # Assuming the input DataFrame is named 'df' and contains columns: action_country, event_root_code
    # If reading from Kafka or Cassandra, replace this line with appropriate read operations.
    # Example for Kafka (assuming topic name and schema are configured):
    # df = spark.read.format("kafka").option("subscribe", "your_topic_name").load()

    if not hasattr(spark.sparkContext._jsc.sc(), 'parallelize') or len(df.columns) < 2:
        raise ValueError("Input DataFrame must contain at least columns: action_country, event_root_code")

    # Group by action_country and collect the most frequent event_root_codes per country
    grouped = df.groupBy("action_country").agg(
        mode("event_root_code", "count(event_root_code)").alias("top_event_roots_with_counts")
    )

    # Unpivot to get individual rows with counts for each top event root code
    unpivoted = grouped.selectExpr("action_country as country_name", "explode(top_event_roots_with_counts) as *").select(
        "country_name", 
        col("event_root_code"), 
        col("count(event_root_code)").alias("event_count")
    )

    # Sort by event count descending and limit to top 3 per action_country using window function approach or manual grouping
    ranked = unpivoted.withColumn(
        "rank", row_number().over(Window.partitionBy("country_name").orderBy(desc("event_count")))
    ).filter(col("rank") <= 3).drop("rank")

    # Final output: country, event_root_code, count (sorted by country then rank)
    result = ranked.order_by("action_country", "rank")

    print(result.show(truncate=False))

if __name__ == "__main__":
    main()
