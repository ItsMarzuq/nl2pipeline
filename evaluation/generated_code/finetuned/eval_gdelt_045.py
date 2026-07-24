from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count

spark = SparkSession.builder.appName('REBINSAnalysis').getOrCreate()

df = spark.read.csv('data/rebins_events_sample.csv', header=True)

# Define violent and non-violent columns
violent_cols = ['REB', 'INS']
non_violent_cols = ['HLH', 'MED', 'ENT', 'EDU', 'REL', 'HLH', 'HLH', 'HLH', 'HLH', 'HLH']

# Aggregate counts by date and event type
df_aggregated = df.groupBy('event_date').agg(
    count(col('REB')).alias('violent_count'),
    count(col('INS')).alias('violent_count')
)

# Write to Cassandra
df_aggregated.write \
    .format('org.apache.spark.sql.cassandra') \
    .options(table='daily_event_counts', keyspace='rebins_analysis') \
    .mode('append') \
    .save()
