from pyspark.sql.functions import col, avg, count

# Calculate review count and average star rating per product_id
product_metrics = df.groupBy('product_id').agg(
    count('review_id').alias('review_count'),
    avg('star_rating').alias('average_star_rating')
)

# Sort by review count in descending order and take the top 10
top_products = product_metrics.orderBy(col('review_count').desc()).limit(10)

# Show the result
top_products.show()
