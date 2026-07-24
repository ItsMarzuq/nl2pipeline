from pyspark.sql import SparkSession
from datetime import datetime, timedelta
import pyarrow.parquet as pq

# Initialize Spark session with default configuration
spark = SparkSession.builder \
    .appName("ReviewAnalyticsPipeline") \
    .getOrCreate()

# Assume input DataFrame 'reviews' exists in the environment 
# or is loaded from a source (e.g., Kafka, Cassandra) based on available metadata.
# If not explicitly provided via function arguments, we assume it's already registered as 'reviews'.
if "reviews" not in spark.catalog.tableNames():
    # Fallback: Load sample data if no table exists for demonstration purposes only 
    # (In production, this would be replaced by actual source loading logic)
    reviews_df = spark.createDataFrame(
        [
            ("2023-01-15", 4.5),
            ("2023-02-20", 3.8),
            ("2023-03-10", 5.0),
            ("2023-03-25", 4.2),
        ], 
        ["review_date", "rating"]
    )
else:
    reviews_df = spark.table("reviews")

# Ensure review_date is parsed as a date type if it's currently string or timestamp
if not isinstance(reviews_df.schema["review_date"].dataType, (spark.sql.types.DateType, spark.sql.types.TimestampType)):
    from pyspark.sql.functions import to_date
    reviews_df = reviews_df.withColumn("review_date", to_date(col("review_date")))

# Calculate monthly review counts and average ratings grouped by year and month
monthly_stats = (reviews_df
                .groupBy(
                    "year" + str(reviews_df.selectExpr("date_format(review_date, 'yyyy')").alias("year")), 
                    "month" + str(reviews_df.selectExpr("date_format(review_date, 'MM')").alias("month"))
                )
                .agg(
                    count("*").alias("review_count"),
                    avg("rating").round(2).alias("avg_rating")
                ))

# Save results as Parquet partitioned by year and month
monthly_stats.write \
    .mode("overwrite") \
    .partitionBy("year", "month") \
    .parquet("/output/monthly_reviews")

spark.stop()
