from pyspark.sql.functions import col

filtered_df = df.filter(col('helpful_votes') > 50)

filtered_df.write.format('org.apache.spark.sql.cassandra').options(table='high_helpful_reviews', keyspace='amazon_reviews').save()
