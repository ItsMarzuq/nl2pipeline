from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = SparkSession.builder.appName('GDELT Sports Filter').getOrCreate()

df = spark.read.csv('data/gdelt/gdelt_events_sample.csv', header=True)

sports_df = df.filter(col('actor1_type1') == 'ATH' | col('actor2_type1') == 'ATH')

sports_df.write.format('org.apache.spark.sql.cassandra').options(table='gdelt_events', keyspace='your_keyspace_name').mode('append').save()
