from pyspark.sql.functions import mode, count

# Group by action_country and get the top 3 most frequent event_root_codes with their counts
result = df.groupBy('action_country', 'event_root_code').agg(count('event_id').alias('event_count')).orderBy('action_country', 'event_count', ascending=[True, False]).limit(3)

# Write the result to Kafka and Cassandra
result.write \
    .format('org.apache.spark.sql.kafka010') \
    .options(topic='top_event_counts') \
    .save()

result.write \
    .format('org.apache.spark.sql.cassandra') \
    .options(table='top_event_counts', keyspace='your_keyspace') \
    .mode('append') \
    .save()
