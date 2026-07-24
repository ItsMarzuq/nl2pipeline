from pyspark.sql import functions as F

# Aggregate data by event_date to get count of events and average tone
df_aggregated = df.groupBy('event_date').agg(
    F.count('*').alias('event_count'),
    F.avg('tone').alias('average_tone')
)

# Write the result to Parquet format
df_aggregated.write.mode('overwrite').parquet('output/entertainment_event_metrics.parquet')
