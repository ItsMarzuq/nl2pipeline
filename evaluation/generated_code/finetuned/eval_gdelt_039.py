from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, count, weekofyear

spark = SparkSession.builder.appName('ScienceHealthMetrics').getOrCreate()

df = spark.read.csv('data/science_health_events_sample.csv', header=True)

weekly_metrics = df.groupBy(weekofyear(col('event_date')).alias('week_number')
                    .agg(count('*').alias('event_count'), avg(col('tone')).alias('average_tone'))

weekly_metrics.write.mode('overwrite').partitionBy('year', 'week_number').parquet('outputs/weekly_metrics/')
