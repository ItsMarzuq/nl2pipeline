from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, count

spark = SparkSession.builder.appName('ScienceHealthSummary').getOrCreate()

# Load data from Kafka topic 'science_health_events'
df = spark.read.csv('data/kafka/science_health_events_sample.csv', header=True)

# Calculate daily event counts and average tone
daily_summary = df.groupBy('event_date').agg(
    count('*').alias('event_count'),
    avg('tone').alias('average_tone')
)

# Write the result to Cassandra keyspace 'analytics' table 'daily_summaries'
daily_summary.write \
    .format('org.apache.spark.sql.cassandra') \
    .options(table='daily_summaries', keyspace='analytics') \
    .mode('append') \
    .save()
