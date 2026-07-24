from pyspark.sql.functions import col, to_date

# Clean invalid dates by converting them to null if they are not valid
df_cleaned = df.withColumn('event_date', to_date(col('event_date'), 'yyyy-MM-dd').na.fill(None))

# Remove duplicate global_event_id values keeping the first occurrence
df_unique = df_cleaned.dropDuplicates(subset=['global_event_id'])

# Write the cleaned and deduplicated DataFrame to Parquet
df_unique.write.parquet('output/gdelt_curated.parquet')
