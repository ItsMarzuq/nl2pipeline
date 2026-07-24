from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count

spark = SparkSession.builder.appName('GDELT Entertainment Events').getOrCreate()

df = spark.read.csv('data/gdelt/gdelt_events_sample.csv', header=True)

entertainment_df = df.filter(col('actor1_type1') == 'MED')
daily_counts = entertainment_df.groupBy('event_date').agg(count('*').alias('event_count'))

daily_counts.write.format('org.apache.spark.sql.cassandra').options(table='gdelt_daily_counts', keyspace='your_keyspace_name').mode('append').save()
