from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count

spark = SparkSession.builder.appName('ReviewAnalysis').getOrCreate()

df = spark.read.csv('data/reviews_sample.csv', header=True)

verified_df = df.filter(col('verified') == 'Y')
unverified_df = df.filter(col('verified') != 'Y')

category_verified_counts = verified_df.groupBy('product_category').agg(count('*').alias('review_count'))
category_unverified_counts = unverified_df.groupBy('product_category').agg(count('*').alias('review_count'))

result = category_verified_counts.crossJoin(category_unverified_counts)

result.write.mode('overwrite').csv('outputs/reviews_analysis.csv')
