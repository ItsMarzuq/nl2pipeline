from pyspark.sql.functions import min, max, avg, count

# Group by product_category and calculate aggregate metrics
result_df = df.groupBy('product_category').agg(
    min('star_rating').alias('min_star_rating'),
    max('star_rating').alias('max_star_rating'),
    avg('star_rating').alias('avg_star_rating'),
    count('review_id').alias('total_review_count')
)

# Display the result
result_df.show()
