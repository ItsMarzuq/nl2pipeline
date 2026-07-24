from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, count

spark = SparkSession.builder.appName('SentimentAnalysis').getOrCreate()

df = spark.read.csv('data/input/reviews_sample.csv', header=True)

positive_keywords = ['great', 'love', 'excellent']
negative_keywords = ['broken', 'disappointed', 'terrible']

def classify_sentiment(row):
    text_lower = row['review_body'].lower()
    if any(keyword in text_lower for keyword in positive_keywords):
        return 'positive'
    elif any(keyword in text_lower for keyword in negative_keywords):
        return 'negative'
    else:
        return 'neutral'

df_with_sentiment = df.withColumn('sentiment', classify_sentiment(col('review_body')))

label_counts = df_with_sentiment.groupBy('sentiment').agg(count('sentiment').alias('count'))

label_counts.write.mode('overwrite').csv('outputs/cassandra')
label_counts.write.format('org.apache.spark.sql.cassandra').options(table='sentiment_labels', keyspace='your_keyspace_name').mode('append').save()
