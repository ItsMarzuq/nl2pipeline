from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count

spark = SparkSession.builder.appName('ReviewAnalysis').getOrCreate()

df = spark.read.csv('data/reviews.csv', header=True)

positive_reviews = df.filter(col('star_rating') >= 4).groupBy('product_category').agg(count('*').alias('positive_count'))
negative_reviews = df.filter(col('star_rating') < 4).groupBy('product_category').agg(count('*').alias('negative_count'))

result = positive_reviews.crossJoin(negative_reviews)

result.write.csv('outputs/review_counts.csv', header=True)
