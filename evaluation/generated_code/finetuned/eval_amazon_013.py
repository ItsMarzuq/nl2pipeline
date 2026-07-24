from pyspark.sql.functions import col, sum as sf, avg as af

# Calculate the sum of helpful_votes and total_votes per product_category
df_grouped = df.groupBy('product_category').agg(
    sf(col('helpful_votes')).alias('total_helpful_votes'),
    sf(col('total_votes')).alias('total_votes')
)

# Calculate the category-level helpfulness ratio
df_with_ratio = df_grouped.withColumn('helpfulness_ratio', af(col('total_helpful_votes') / col('total_votes')))

# Select and order the final output
result_df = df_with_ratio.select('product_category', 'total_helpful_votes', 'total_votes', 'helpfulness_ratio').orderBy('helpfulness_ratio', ascending=False)
