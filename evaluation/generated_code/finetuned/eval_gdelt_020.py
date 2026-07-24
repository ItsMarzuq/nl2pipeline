from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, weekofyear

spark = SparkSession.builder.appName('ToneAnalysis').getOrCreate()

data = spark.read.csv('data/tone_events_sample.csv', header=True)

filtered_data = data.filter(col('category') == 'Science' | col('category') == 'Health')

weekly_tone_avg = filtered_data.groupBy(weekofyear(col('event_date')).alias('week_number')).agg(avg(col('tone')).alias('average_tone'))

weekly_tone_avg.write.csv('outputs/weekly_tone_average.csv', header=True)
