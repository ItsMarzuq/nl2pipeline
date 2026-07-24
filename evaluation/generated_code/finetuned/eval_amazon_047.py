from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, count, month

spark = SparkSession.builder.appName('ReviewTrendAnalysis').getOrCreate()

df = spark.read.csv('data/reviews.csv', header=True)

monthly_reviews_df = df.groupBy(month(col('review_date')).alias('month')) \
    .agg(count('*').alias('review_count'), avg(col('star_rating')).alias('average_rating'))

monthly_reviews_df.write.format('org.apache.spark.sql.cassandra') \
    .options(table='trend', keyspace='reviews_keyspace') \
    .mode('append') \
    .save()
