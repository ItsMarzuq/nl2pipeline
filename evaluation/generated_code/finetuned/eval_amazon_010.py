from pyspark.sql.functions import col

# Count the number of reviews per product category
category_review_counts = df.groupBy('product_category').agg(count(col('review_id')).alias('review_count'))

# Display the results
category_review_counts.show()
