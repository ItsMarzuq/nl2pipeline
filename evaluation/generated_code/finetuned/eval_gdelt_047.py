from pyspark.sql import SparkSession
from pyspark.sql.functions import weekofyear, avg, col, lag

spark = SparkSession.builder.appName('BusinessTrendAnalysis').getOrCreate()

df = spark.read.csv('data/business_events_sample.csv', header=True)

weekly_metrics = df.groupBy(weekofyear(col('event_date')).alias('week_number')) \
    .agg(avg(col('tone')).alias('average_tone'))

trend_data = weekly_metrics.withColumn('previous_week_average_tone', lag('average_tone', 1)) \
    .withColumn('week_over_week_change', col('average_tone') - col('previous_week_average_tone')) \
    .withColumn('percentage_change', (col('week_over_week_change') / col('previous_week_average_tone')).cast('float'))

trend_data.write.format('org.apache.spark.sql.cassandra').options(table='business_trends', keyspace='business_analytics').mode('append').save()
