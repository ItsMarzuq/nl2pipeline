from pyspark.sql.functions import col, count

# Remove duplicates based on global_event_id, keeping the first occurrence
df_unique = df.dropDuplicates(subset=['global_event_id'])

# Write the result to Cassandra
df_unique.write \
    .format('org.apache.spark.sql.cassandra') \
    .options(table='events', keyspace='your_keyspace_name') \
    .mode('overwrite') \
    .save()
