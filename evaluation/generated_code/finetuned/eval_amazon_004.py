from pyspark.sql.functions import col

filtered_df = df.filter(col('helpful_votes') > 0)
filtered_df.write.csv('output/product_b_reviews_with_helpful_votes.csv', header=True)
