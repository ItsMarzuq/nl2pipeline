from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg

spark = SparkSession.builder.appName('BusinessEventAnalysis').getOrCreate()

df = spark.read.csv('data/business_events_sample.csv', header=True)

filtered_df = df.filter(col('actor1_type') == 'BUS' | col('actor2_type') == 'BUS')
average_tone_df = filtered_df.groupBy().agg(avg('avg_tone').alias('average_avg_tone'))
negative_tone_df = average_tone_df.filter(average_tone_df['average_avg_tone'] < 0)

negative_tone_df.write.csv('output/business_events_negative_tone.csv', header=True)
