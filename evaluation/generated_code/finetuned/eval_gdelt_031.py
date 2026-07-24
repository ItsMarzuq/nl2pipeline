from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count

spark = SparkSession.builder.appName('QualityReport').getOrCreate()

df = spark.read.csv('data/globals/globals_events_sample.csv', header=True)

# Count invalid dates (assuming valid format is YYYY-MM-DD)
invalid_dates_count = df.filter(col('event_date') < '2019-01-01' | col('event_date') > '2023-12-31').count()

# Count unknown actor types
unknown_actor_types_count = df.filter(col('actor_type') not in ['RELEASER', 'DISTRIBUTOR']).count()

# Count missing countries
missing_countries_count = df.filter(col('country') == '').count()

# Count duplicate global_event_id values
duplicate_global_event_ids_count = df.groupBy('global_event_id').count().filter(col('count') > 1).count()

# Create quality report DataFrame
quality_report = spark.createDataFrame([
    ('Invalid Dates', invalid_dates_count),
    ('Unknown Actor Types', unknown_actor_types_count),
    ('Missing Countries', missing_countries_count),
    ('Duplicate Global Event IDs', duplicate_global_event_ids_count)
], ['Quality Metric', 'Count'])

# Write quality report to Cassandra
quality_report.write \
    .format('org.apache.spark.sql.cassandra') \
    .options(table='quality_metrics', keyspace='data_quality') \
    .mode('append') \
    .save()
