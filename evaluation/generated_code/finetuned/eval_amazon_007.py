from pyspark.sql.functions import col, lower

verified_reviews = df.filter(col('verified_purchase') == 'Y')
positive_keywords = ['great', 'love', 'excellent']
filtered_reviews = verified_reviews.filter(lower(col('review_body')).rlike('|'.join(positive_keywords)))
filtered_reviews.show()
