from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = SparkSession.builder \
    .appName('HealthEventsToCassandra') \
    .getOrCreate()

df = spark.read.csv('data/health_events_sample.csv', header=True)

filtered_df = df.filter(col('category') == 'HEALTH')

filtered_df.write \
    .format('org.apache.spark.sql.cassandra') \
    .options(table='health_events', keyspace='public_health') \
    .mode('append') \
    .save()
