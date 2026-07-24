from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, weekofyear, roll

spark = SparkSession.builder.appName('HealthToneAnalysis').getOrCreate()

df = spark.read.csv('data/health_events_sample.csv', header=True)

# Filter for health-related events and calculate weekly average tone
weekly_tone_df = df.filter(df.category == 'HEALTH') \
    .groupBy(weekofyear('event_date').alias('week_number')) \
    .agg(avg('tone').alias('average_tone'))

# Calculate rolling 4-week average
rolling_tone_df = weekly_tone_df.withColumn('rolling_average', roll('average_tone', 4, 'week_number'))

# Select relevant columns for analysis
result_df = rolling_tone_df.select('week_number', 'average_tone', 'rolling_average')

# Save the result to Cassandra
result_df.write \
    .format('org.apache.spark.sql.cassandra') \
    .options(table='health_tone_analysis', keyspace='your_keyspace_name') \
    .mode('append') \
    .save()
