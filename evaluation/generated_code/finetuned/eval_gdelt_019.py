from pyspark.sql import SparkSession
from pyspark.sql.functions import col, dayofweek, when

spark = SparkSession.builder.appName('EntertainmentEventAnalysis').getOrCreate()

df = spark.read.csv('data/entertainment_events_sample.csv', header=True)

# Filter for entertainment-related actors
entertainment_df = df.filter(col('actor_type') == 'ENTERTAINMENT')

# Calculate weekend and weekday event counts
weekend_counts = entertainment_df.filter(when(dayofweek(col('event_date')).isin(6, 7), col('event_id')).count())
weekday_counts = entertainment_df.filter(~dayofweek(col('event_date')).isin(6, 7)).count()

# Output results to Cassandra
weekend_counts.write \
    .format('org.apache.spark.sql.cassandra') \
    .options(table='entertainment_weekend_events', keyspace='analytics') \
    .mode('append') \
    .save()

weekday_counts.write \
    .format('org.apache.spark.sql.cassandra') \
    .options(table='entertainment_weekday_events', keyspace='analytics') \
    .mode('append') \
    .save()
