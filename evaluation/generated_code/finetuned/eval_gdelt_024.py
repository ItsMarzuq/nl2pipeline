from pyspark.sql.functions import col, weekofyear, lag

# Calculate weekly event counts per actor1_country
weekly_counts = df.groupBy('actor1_country', weekofyear('event_date')).count()

# Calculate percentage change from the previous week
weekly_counts_with_change = weekly_counts.withColumn(
    'percent_change',
    ((col('count') - lag(col('count'), 1, 0).over(order_by=col('weekofyear')))) / col('count').over(lag(col('count'), 1, 0).over(order_by=col('weekofyear'))) * 100)

# Select the required columns
result = weekly_counts_with_change.select('actor1_country', 'percent_change')

# Write to Cassandra
result.write \
    .format('org.apache.spark.sql.cassandra') \
    .options(table='weekly_event_trends', keyspace='your_keyspace_name') \
    .mode('append') \
    .save()
