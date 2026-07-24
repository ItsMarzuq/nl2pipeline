from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, count

spark = SparkSession.builder.appName('EventAnalysis').getOrCreate()

df = spark.read.csv('data/events_sample.csv', header=True)

domestic_events = df.filter(col('actor1_country') == col('actor2_country'))
cross_border_events = df.filter(col('actor1_country') != col('actor2_country'))

domestic_tone_avg = domestic_events.agg(avg('avg_tone').alias('average_tone')).collect()[0]['average_tone']
cross_border_tone_avg = cross_border_events.agg(avg('avg_tone').alias('average_tone')).collect()[0]['average_tone']

result_df = df.groupBy(col('actor1_country'), col('actor2_country')).agg(count('*').alias('event_count'))

result_df.write.csv('outputs/event_volume_by_actor_pair.csv', header=True)
