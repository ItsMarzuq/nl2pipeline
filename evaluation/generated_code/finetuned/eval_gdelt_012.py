from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, count

spark = SparkSession.builder.appName('EventAnalysis').getOrCreate()

df = spark.read.csv('data/events_sample.csv', header=True)

result_df = df.filter(col('actor_category').isin('BUS', 'HLH', 'SCI', 'ENT')) \
    .groupBy('actor_category') \
    .agg(avg('tone').alias('average_tone'), count('*').alias('event_count'))

result_df.write.mode('overwrite').csv('outputs/event_analysis.csv')
