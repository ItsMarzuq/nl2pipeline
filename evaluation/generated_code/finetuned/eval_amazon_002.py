from pyspark.sql.functions import col

filtered_df = df.filter(col('helpful_votes') > 50)
result_df = filtered_df.select('product_id', 'star_rating', 'review_headline', 'helpful_votes')
result_df.show()
