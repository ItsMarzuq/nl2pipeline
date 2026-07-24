from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg

spark = SparkSession.builder.appName('CrossBorderEvents').getOrCreate()

df = spark.read.csv('data/events_sample.csv', header=True)

cross_border_df = df.filter((col('actor1_country') != '').and_(col('actor2_country') != '') and col('actor1_country') != col('actor2_country'))
negative_tone_df = cross_border_df.groupBy('event_id').agg(avg(col('avg_tone')).alias('average_tone')).filter(col('average_tone') < 0)

negative_tone_df.write.csv('output/negative_crossborder_events.csv', header=True)
