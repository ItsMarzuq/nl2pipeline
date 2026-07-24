from pyspark.sql.functions import col, lower

positive_keywords = ['great', 'love']

filtered_df = df.filter(
    (col('star_rating').isin(1, 2)) & 
    (lower(col('review_text')).rlike('|'.join(positive_keywords)))
)

filtered_df.write.csv('output/inconsistent_reviews.csv')
