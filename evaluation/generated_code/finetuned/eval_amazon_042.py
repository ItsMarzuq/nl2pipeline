from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count

spark = SparkSession.builder.appName('CategoryCounts').getOrCreate()

df = spark.read.csv('data/amazon_reviews_sample.csv', header=True)

category_counts_df = df.groupBy('product_category').agg(count('*').alias('review_count'))

category_counts_df.write.format('org.apache.spark.sql.cassandra') \
    .options(table='category_counts', keyspace='amazon_reviews') \
    .mode('overwrite') \
    .save()
