from pyspark.sql.functions import avg, count

# Aggregate review count and average star rating by product category
df_summary = df.groupBy('product_category').agg(
    count('review_id').alias('review_count'),
    avg('star_rating').alias('average_star_rating')
)

# Save the summary as Parquet partitioned by product_category
df_summary.write.partitionBy('product_category').parquet('output/summary.parquet')
