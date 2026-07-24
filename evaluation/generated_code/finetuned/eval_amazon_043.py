from pyspark.sql.functions import col

# Filter for verified purchase reviews
df_verified = df.filter(col('verified_purchase') == 'Y')

# Write the filtered DataFrame to a Cassandra table
df_verified.write \
    .format('org.apache.spark.sql.cassandra') \
    .options(table='verified_reviews', keyspace='amazon_reviews') \
    .mode('append') \
    .save()
