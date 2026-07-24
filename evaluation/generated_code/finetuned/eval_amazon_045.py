from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, count

spark = SparkSession.builder.appName('ProductReviewsSummary').getOrCreate()

df = spark.read.csv('data/product_reviews.csv', header=True)

category_summary = df.groupBy('product_category') \
    .agg(avg('star_rating').alias('average_star_rating'), 
         count('review_id').alias('review_count'))

category_summary.write.format('org.apache.spark.sql.cassandra') \
    .options(table='category_reviews', keyspace='ecommerce') \
    .mode('append') \
    .save()
