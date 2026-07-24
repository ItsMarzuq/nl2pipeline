from pyspark.sql.functions import col, when, lower

positive_keywords = ['good', 'excellent', 'amazing', 'fantastic', 'great']
negative_keywords = ['bad', 'terrible', 'awful', 'horrible', 'poor']

df_with_sentiment = df.withColumn(
    'sentiment_label',
    when(lower(col('review_body')).rlike('|'.join(positive_keywords)), 'positive')
    .otherwise(when(lower(col('review_body')).rlike('|'.join(negative_keywords)), 'negative')
    .otherwise('neutral')
)

df_with_sentiment.write.parquet('output/enriched_reviews.parquet')
