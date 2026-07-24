from pyspark.sql.functions import col, avg, count

# Calculate total helpful votes per product
df_with_votes = df.groupBy('product_id').agg(
    sum(col('helpful_votes')).alias('total_helpful_votes')
)

# Join with the original dataframe to get review_count and average_rating
result_df = df.withColumn('review_count', count('*').over(Window.partitionBy('product_id'))) \
              .groupBy('product_id') \
              .agg(avg(col('star_rating')).alias('average_rating'), count('*').alias('review_count'))

# Join the two dataframes on product_id to get total_helpful_votes
result_df = result_df.join(df_with_votes, on='product_id', how='left')

# Select the required columns and order by total_helpful_votes descending
result_df = result_df.select(
    col('product_id'),
    col('total_helpful_votes').alias('total_helpful_votes'),
    col('review_count'),
    col('average_rating')
).orderBy(col('total_helpful_votes').desc())

# Take the top 5 results
result_df = result_df.limit(5)

# Write to Kafka topic
result_df.write \
    .format('org.apache.spark.sql.kafka010') \
    .options(topic='product_ratings_summary', partitionerClass='org.apache.spark.sql.kafka.producer.Partitioner') \
    .save()
