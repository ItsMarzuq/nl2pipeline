from pyspark.sql.functions import col, count, avg, month

monthly_reviews = df.groupBy(month(col('review_date')).alias('review_month')) \
    .agg(count('review_id').alias('review_count'), avg('star_rating').alias('average_star_rating')) \
    .orderBy(col('review_month'))

monthly_reviews.write.csv('output/monthly_review_metrics.csv', header=True)
