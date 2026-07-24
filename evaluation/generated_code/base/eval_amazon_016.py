from pyspark.sql import SparkSession
from datetime import datetime

# Initialize Spark session (adjust configuration as needed for your environment)
spark = SparkSession.builder \
    .appName("ReviewVolumeAndRatingAnalysis") \
    .getOrCreate()

# Assume the input DataFrame is named 'reviews' and contains columns: review_date, star_rating
# If reading from a source like Kafka or Cassandra, replace this line with appropriate read operations.
# Example for CSV/Parquet (replace path/source as per your metadata):
# reviews = spark.read.csv("path/to/reviews", header=True) 
reviews_df = spark.table("reviews")  # Placeholder: adjust to actual table name if reading from Kafka/Cassandra

# Ensure review_date is parsed correctly as a date type
if "review_date" in reviews_df.columns and reviews_df.schema["review_date"].dataType != datetime.date.__class__:
    reviews_df = reviews_df.withColumn(
        "review_date", 
        F.to_date(F.col("review_date"))  # Adjust function based on actual column format (string, timestamp, etc.)
    )

# Group by year and month to calculate monthly volume and average star rating
monthly_stats = reviews_df.groupBy(
    F.year("review_date").alias("year"), 
    F.month("review_date").alias("month")
).agg(
    F.count("*").alias("volume"),
    F.avg("star_rating").alias("avg_star_rating")
)

# Sort chronologically by year and month
monthly_stats = monthly_stats.orderBy(F.col("year"), F.col("month"))

# Display or save the result (adjust output location/format as per requirements)
monthly_stats.show()

# Optional: Save to a file for downstream processing
# monthly_stats.write.parquet("/path/to/output/monthly_reviews")
