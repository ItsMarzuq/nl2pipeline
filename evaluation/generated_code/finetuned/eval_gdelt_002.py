from pyspark.sql import SparkSession

spark = SparkSession.builder.appName('ScientificEvents').getOrCreate()

df = spark.read.csv('data/kafka/events_sample.csv', header=True)

filtered_df = df.filter((df['actor1_type1'].isin('SCI', 'EDU')) | (df['actor2_type1'].isin('SCI', 'EDU')))

output_path = 'outputs/cassandra/scientific_events'
filtered_df.write.format('org.apache.spark.sql.cassandra').options(table='events').mode('append').save(output_path)
