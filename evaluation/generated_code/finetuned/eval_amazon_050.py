from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, count

spark = SparkSession.builder.appName('ProductCategorySummary').getOrCreate()

df = spark.read.csv('data/amazon_reviews_sample.csv', header=True)

# Filter for verified purchases
verified_df = df.filter(col('verified_purchase') == 'Y')

# Calculate metrics
summary_df = (
    df.groupBy('product_id', 'product_category')
      .agg(
          count('*').alias('review_count'),
          sum(col('helpful_votes')).alias('total_helpful_votes'),
          avg(col('star_rating')).alias('average_rating')
      )
)

# Add verified purchase metrics
verified_summary_df = (
    verified_df.groupBy('product_id', 'product_category')
              .agg(
                  count('*').alias('verified_review_count'),
                  sum(col('helpful_votes')).alias('total_verified_helpful_votes')
              )
)

# Merge the two summaries
result_df = summary_df.join(verified_summary_df, on=('product_id', 'product_category'), how='left')

# Calculate helpfulness ratio
result_df = result_df.withColumn('helpfulness_ratio', (col('total_helpful_votes') / col('review_count')).cast('double'))

# Write to Cassandra
result_df.write \
    .format('org.apache.spark.sql.cassandra') \
    .options(table='product_category_summary', keyspace='amazon_keyspace') \
    .mode('append') \
    .save()
