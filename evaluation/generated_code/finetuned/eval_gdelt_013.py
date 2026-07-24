from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when

spark = SparkSession.builder.appName('EventClassification').getOrCreate()

df = spark.read.csv('data/generic_events_sample.csv', header=True)

# Define violent and non-violent events based on quad_class
violence_df = df.filter(when(col('quad_class') == 'REB', col('actor1_type1')).isin('REB', 'INS') | 
                        when(col('quad_class') == 'INS', col('actor1_type1')).isin('REB', 'INS'))

# Count violent and non-violent events
violent_count = violence_df.filter(when(col('quad_class') == 'REB', col('quad_class') == 'INS').isNotNull()).count()
non_violent_count = violence_df.filter(when(col('quad_class') == 'REB', col('quad_class') == 'INS').isNull()).count()

# Output results to Cassandra
violence_df.write.format('org.apache.spark.sql.cassandra').options(table='event_counts').mode('append').save(keyspace='global_events')
