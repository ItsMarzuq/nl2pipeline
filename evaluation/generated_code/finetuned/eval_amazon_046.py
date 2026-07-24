from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count

spark = SparkSession.builder.appName('SentimentAnalysis').getOrCreate()

# Load data
df = spark.read.csv('data/reviews_sample.csv', header=True)

# Define keywords for sentiment analysis
positive_keywords = ['excellent', 'amazing', 'great', 'perfect', 'love']
negative_keywords = ['terrible', 'awful', 'horrible', 'bad', 'hate']
neutral_keywords = ['okay', 'average', 'fine', 'good', 'decent']

# Function to determine sentiment based on keywords
def get_sentiment(row):
    text_lower = row['review_body'].lower()
    if any(word in text_lower for word in positive_keywords):
        return 'positive'
    elif any(word in text_lower for word in negative_keywords):
        return 'negative'
    else:
        return 'neutral'

# Apply sentiment analysis
df_with_sentiment = df.withColumn('sentiment', get_sentiment)

# Group by product category and count sentiments
result_df = df_with_sentiment.groupBy('product_category').agg(
    count(col('review_id')).alias('total_reviews'),
    countFilter(col('sentiment') == 'positive').alias('positive_count'),
    countFilter(col('sentiment') == 'negative').alias('negative_count'),
    countFilter(col('sentiment') == 'neutral').alias('neutral_count')
)

# Write result to Cassandra
result_df.write \
    .format('org.apache.spark.sql.cassandra') \
    .options(table='product_sentiment_counts', keyspace='ecommerce_keyspace') \
    .mode('append') \
    .save()
