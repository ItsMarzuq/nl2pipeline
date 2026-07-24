from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, lag, when

spark = SparkSession.builder.appName('EventVolumeAnalysis').getOrCreate()

df = spark.read.csv('data/events_sample.csv', header=True)

# Calculate seven-day rolling average of event volume per actor category
rolling_avg_df = df.groupBy('actor_category') \
    .agg(avg(col('event_volume')).alias('avg_event_volume'))

# Identify unusually large increases by comparing with the previous week's average
trend_analysis_df = rolling_avg_df.withColumn(
    'previous_week_avg', lag(col('avg_event_volume'), 1)
).withColumn(
    'increase_flag', when(col('avg_event_volume') > col('previous_week_avg') * 1.5, 'HIGH_INCREASE').otherwise('NORMAL')
)

# Write the result to Cassandra
trend_analysis_df.write \
    .format('org.apache.spark.sql.cassandra') \
    .options(table='event_trends', keyspace='analytics') \
    .mode('append') \
    .save()
