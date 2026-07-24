from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, count

spark = SparkSession.builder.appName('SentimentAnalysis').getOrCreate()

df = spark.read.csv('data/sentiment_data.csv', header=True)

filtered_df = df.filter(col('category').isin('BUS', 'HLH', 'SCI', 'ENT', 'REB', 'INS'))

daily_summary = filtered_df.groupBy('event_date').agg(
    count('*').alias('event_count'),
    avg('tone_score').alias('average_tone')
)

daily_summary.write.format('org.apache.spark.sql.cassandra').options(table='daily_sentiment_summary', keyspace='healthcare_sentiment').mode('append').save()
