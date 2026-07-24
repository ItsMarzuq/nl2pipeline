from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count

spark = SparkSession.builder.appName('GDELT Analysis').getOrCreate()

df = spark.read.csv('data/gdelt/gdelt_events_sample.csv', header=True)

result_df = df.groupBy('actor1_type1').agg(count('*').alias('event_count')).orderBy(col('event_count').desc())

result_df.write.mode('overwrite').csv('outputs/gdelt/')
