from pyspark.sql.functions import col

# Drop duplicates based on review_id, keeping the first occurrence of each unique review_id
df_unique_reviews = df.dropDuplicates(subset=['review_id'])

# Write the result to Cassandra
df_unique_reviews.write \
    .format('org.apache.spark.sql.cassandra') \
    .mode('overwrite') \
    .options(table='unique_reviews', keyspace='your_keyspace_name') \
    .save()
