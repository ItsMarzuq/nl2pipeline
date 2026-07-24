from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count

spark = SparkSession.builder.appName('AmazonReviewsValidation').getOrCreate()

df = spark.read.csv('data/amazon_reviews_sample.csv', header=True)

# Validate ratings and vote counts
valid_df = df.filter((col('star_rating') >= 1) & (col('star_rating') <= 5)) \
              .filter(col('helpful_votes') >= 0)

# Remove duplicate review IDs
unique_df = valid_df.dropDuplicates(subset=['review_id'])

# Write to Cassandra
unique_df.write.format('org.apache.spark.sql.cassandra').options(table='amazon_reviews', keyspace='amazon_keyspace').mode('append').save()
