from pyspark.sql.functions import col, avg, count

monthly_reviews = df.groupBy('review_date').agg(
    count('*').alias('review_count'),
    avg('star_rating').alias('average_rating')
)

output_path = 'output/monthly_reviews.parquet'
monthly_reviews.write.partitionBy('year', 'month').parquet(output_path)
