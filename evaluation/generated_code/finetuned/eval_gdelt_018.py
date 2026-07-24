from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count

spark = SparkSession.builder.appName('GDELT Daily Trend').getOrCreate()

df = spark.read.csv('data/gdelt/gdelt_events_sample.csv', header=True)

daily_counts = df.groupBy('event_date').agg(count('*').alias('event_count'))

output_path = 'outputs/gdelt/'
daily_counts.write.mode('overwrite').csv(output_path + 'gdelt_daily_trend.csv')
