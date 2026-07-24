from pyspark.sql.functions import col, avg, sum

# Filter verified reviews with a rating of at least 4 stars
df_filtered = df.filter((col('verified') == 'Y') & (col('star_rating') >= 4))

# Aggregate by product category: count, average star rating, and total helpful votes
df_aggregated = df_filtered.groupBy('product_category').agg(
    count('*').alias('review_count'),
    avg('star_rating').alias('average_star_rating'),
    sum('helpful_votes').alias('total_helpful_votes')
)

# Write the result to Parquet
df_aggregated.write.mode('overwrite').parquet('output/verified_reviews_summary.parquet')
