from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, count

spark = SparkSession.builder.appName('BusinessEventSummary').getOrCreate()

df = spark.read.csv('data/business_events_sample.csv', header=True)

business_df = df.filter(df['category'] == 'BUSINESS')

country_summary = business_df.groupBy('country').agg(
    avg('average_tone').alias('avg_tone'),
    count('event_id').alias('event_count')
)

country_summary.write.format('org.apache.spark.sql.cassandra').options(table='business_event_summary', keyspace='your_keyspace_name').mode('append').save()
