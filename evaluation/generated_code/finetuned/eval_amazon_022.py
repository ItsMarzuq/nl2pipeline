from pyspark.sql.functions import col, lower

negative_keywords = ['broken', 'disappointed']

filtered_df = df.filter(
    (col('star_rating').isin(4, 5)) & 
    (lower(col('review_text')).rlike('|'.join(negative_keywords)))
)

filtered_df.show()
