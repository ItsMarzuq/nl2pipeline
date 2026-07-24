from pyspark.sql import functions as F

# Calculate metrics per action_country
df_summary = df.groupBy('action_country').agg(
    F.count('*').alias('event_volume'),
    F.sumIf('is_violent', 1).alias('violent_event_count'),
    F.avg('tone').alias('average_tone')
)

# Persist the result to Parquet
df_summary.write.mode('overwrite').parquet('output/summary.parquet')
