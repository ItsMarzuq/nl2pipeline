from pyspark.sql import SparkSession

spark = SparkSession.builder.appName('EventCounts').getOrCreate()

df = spark.read.csv('data/events_sample.csv', header=True)

result_df = df.groupBy('action_country').count().orderBy('event_count', ascending=False)

result_df.write.mode('overwrite').csv('outputs/')
