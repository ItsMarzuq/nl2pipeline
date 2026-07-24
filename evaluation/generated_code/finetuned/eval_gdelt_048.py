from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count

spark = SparkSession.builder.appName('GDELT_Cleanup').getOrCreate()

df = spark.read.csv('data/gdelt/gdelt_events_sample.csv', header=True)

# Clean invalid actor codes and dates
valid_actor_codes = ['ATH', 'INS', 'REB', 'MED', 'ENT', 'HLH', 'REL', 'EDU', 'BUS', 'SCI']
df_cleaned = df.filter(
    col('actor1_country').isin(valid_actor_codes) & 
    col('actor2_country').isin(valid_actor_codes) &
    (col('event_date') >= '2023-01-01' | col('event_date') <= '2024-12-31')
)

# Deduplicate global_event_id
df_deduped = df_cleaned.groupBy('global_event_id').agg(count('*').alias('event_count')).filter(col('event_count') == 1).select('global_event_id')
df_final = df_cleaned.filter(df_cleaned['global_event_id'].isin(df_deduped['global_event_id']))

# Write to Cassandra
df_final.write \
    .format('org.apache.spark.sql.cassandra') \
    .options(table='gdelt_events', keyspace='your_keyspace_name') \
    .mode('append') \
    .save()
