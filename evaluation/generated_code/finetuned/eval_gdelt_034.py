from pyspark.sql import SparkSession

spark = SparkSession.builder.appName('GDELT Sports Events').getOrCreate()

df = spark.read.csv('data/gdelt/gdelt_events_sample.csv', header=True)

sports_df = df.filter(df.actor1_type == 'ATH')

sports_df.write.parquet('outputs/gdelt/sports_events.parquet')
