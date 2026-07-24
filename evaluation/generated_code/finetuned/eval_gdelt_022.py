from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, lag

spark = SparkSession.builder.appName('REB_INS_EventCounts').getOrCreate()

df = spark.read.csv('data/reb_ins_events_sample.csv', header=True)

daily_counts = df.groupBy('event_date').agg(count('*').alias('event_count'))

day_over_day_change = daily_counts.withColumn(
    'previous_day_count', lag('event_count', 1).over(order_by='event_date')
).withColumn(
    'day_over_day_change', col('event_count') - col('previous_day_count')
)

output_path = 'outputs/reb_ins_daily_trends/'
day_over_day_change.write.mode('overwrite').csv(output_path, header=True)
