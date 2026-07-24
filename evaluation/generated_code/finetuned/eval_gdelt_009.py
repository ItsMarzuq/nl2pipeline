from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lower

spark = SparkSession.builder.appName('GCRLEventFiltering').getOrCreate()

df = spark.read.csv('data/gcr_events_sample.csv', header=True)

filtered_df = df.filter(
    (col('action_country').isNotNull()) & 
    (col('action_location').isNotNull()) & 
    col('source_url').isNotNull()
).filter(lower(col('actor1_type1')).isin('REB', 'INS'))

result_df = filtered_df.orderBy(col('event_date').desc())

result_df.write.csv('outputs/gcr_events_filtered.csv', header=True)
