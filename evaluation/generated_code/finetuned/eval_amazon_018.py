from pyspark.sql.functions import col, lower

positive_keywords = ['great', 'love', 'excellent']
filtered_df = df.filter(lower(col('review_body')).rlike('|'.join(positive_keywords)))
filtered_df.show()
