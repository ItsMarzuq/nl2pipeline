from pyspark.sql import functions as F

# Calculate the required metrics
df_summary = df.groupBy('actor1_country').agg(
    F.count('*').alias('event_count'),
    F.avg('avg_tone').alias('average_tone')
)

# Write the result to Parquet partitioned by actor1_country
df_summary.write.partitionBy('actor1_country').parquet('output/country_summaries.parquet')
