from pyspark.sql import functions as F

# Calculate metrics per action_country
df_metrics = df.groupBy('action_country').agg(
    F.count('*').alias('total_events'),
    F.sumIf('event_tone', 'event_tone' < 0).alias('violent_event_count'),
    F.avg('event_tone').alias('average_tone')
)

# Sort by average_tone descending
df_metrics = df_metrics.orderBy(F.desc('average_tone'))

# Write to Cassandra
df_metrics.write \
    .format('org.apache.spark.sql.cassandra') \
    .options(table='country_summary', keyspace='your_keyspace_name') \
    .mode('append') \
    .save()
