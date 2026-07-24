from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, count, sum

spark = SparkSession.builder.appName('ProductReviewsAnalysis').getOrCreate()

df = spark.read.csv('data/product_reviews.csv', header=True)

top_products_df = df.groupBy('product_id') \
    .agg(count('review_id').alias('review_count'), 
         avg('star_rating').alias('average_rating'), 
         sum('helpful_votes').alias('total_helpful_votes')) \
    .orderBy(col('total_helpful_votes').desc()) \
    .limit(10)

top_products_df.write.format('org.apache.spark.sql.cassandra') \
    .options(table='product_metrics', keyspace='ecommerce') \
    .mode('append') \
    .save()
