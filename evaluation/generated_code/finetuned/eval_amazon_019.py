from pyspark.sql.functions import col, lower

negative_keywords = ['broken', 'disappointed', 'terrible']

flagged_reviews_df = df.filter(
    lower(col('review_body')).rlike('|'.join(negative_keywords))
)

# Optionally write the result to a new DataFrame or output format
# flagged_reviews_df.write.csv('output/flagged_reviews.csv')
