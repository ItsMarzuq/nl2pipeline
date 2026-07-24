from pyspark.sql.functions import col, when, avg

# Define keyword mappings for sentiment classification
positive_keywords = ['excellent', 'great', 'good', 'amazing']
negative_keywords = ['terrible', 'bad', 'poor', 'awful']
neutral_keywords = ['average', 'okay', 'fine', 'mediocre']

# Function to classify review sentiment based on keywords
def classify_sentiment(review_text):
    text_lower = review_text.lower()
    if any(keyword in text_lower for keyword in positive_keywords):
        return 'positive'
    elif any(keyword in text_lower for keyword in negative_keywords):
        return 'negative'
    else:
        return 'neutral'

# Apply sentiment classification to the DataFrame
df_with_sentiment = df.withColumn('sentiment', classify_sentiment(col('review_body')))

# Calculate average star rating per category and sentiment
result_df = (
    df_with_sentiment
    .groupBy('product_category')
    .agg(
        avg(when(col('sentiment') == 'positive', col('star_rating')).alias('avg_positive_star_rating')),
        avg(when(col('sentiment') == 'negative', col('star_rating')).alias('avg_negative_star_rating')),
        avg(when(col('sentiment') == 'neutral', col('star_rating')).alias('avg_neutral_star_rating'))
    )
)

# Write the result to Cassandra
result_df.write \
    .format('org.apache.spark.sql.cassandra') \
    .options(table='product_reviews_summary', keyspace='your_keyspace_name') \
    .mode('append') \
    .save()
