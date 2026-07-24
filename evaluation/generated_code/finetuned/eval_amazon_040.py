from pyspark.sql.functions import col, sum as summ, avg, rank

# Calculate total helpful votes per product
df_with_votes = df.groupBy('product_id').agg(summ(col('helpful_votes')).alias('total_helpful_votes'))

# Join with review metrics to get review count and average rating
df_enriched = df_with_votes.join(df.groupBy('product_id').agg(count('review_id').alias('review_count'), avg('star_rating').alias('average_star_rating')), on='product_id')

# Rank products by total helpful votes
df_ranked = df_enriched.withColumn('rank', rank().over(orderBy(col('total_helpful_votes').desc())))

# Select top 10 products and write to Parquet
top_products = df_ranked.filter(col('rank') <= 10).select('product_id', 'review_count', 'average_star_rating', 'rank')
top_products.write.mode('overwrite').parquet('output/top_helpful_products.parquet')
