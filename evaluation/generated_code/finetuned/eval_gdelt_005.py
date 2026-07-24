from pyspark.sql import SparkSession
from pyspark.sql.functions import col, max

spark = SparkSession.builder.appName('HLH Events Analysis').getOrCreate()

df = spark.read.csv('data/health_events_sample.csv', header=True)

# Filter for HLH-related events
hlh_df = df.filter(col('actor_type') == 'HLH')

# Determine the most recent date in the dataset
max_date = max(hlh_df.select(col('event_date')).rdd.map(lambda x: x[0]).collect())

# Filter events within the specified date range
result_df = hlh_df.filter((col('event_date') >= max_date) & (col('event_date') <= max_date))

# Write output to Kafka topic
result_df.write.format('org.apache.spark.sql.kafka-2.8').options(topic='health_events_output').save()
