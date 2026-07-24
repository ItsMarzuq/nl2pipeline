from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, count, when

spark = SparkSession.builder.appName('EventSummary').getOrCreate()

df = spark.read.csv('data/events_sample.csv', header=True)

daily_summary = df.groupBy('event_date').agg(
    count('*').alias('total_events'),
    avg(col('tone')).alias('average_tone'),
    count(when(col('tone') < 0, 1)).alias('violent_events')
)

daily_summary.write.mode('overwrite').csv('outputs/daily_event_summary/')
