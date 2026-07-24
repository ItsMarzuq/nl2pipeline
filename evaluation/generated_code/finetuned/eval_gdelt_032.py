from pyspark.sql.functions import col, trim, to_date

# Clean actor_type_codes by removing leading/trailing spaces
df_cleaned = df.withColumn('actor_type_codes', trim(col('actor_type_codes')))

# Validate event_dates (ensure they are valid dates)
df_validated = df_cleaned.filter(to_date(col('event_dates'), 'yyyy-MM-dd').isNotNull())

# Remove duplicate event_ids, keeping the first occurrence
df_deduplicated = df_validated.dropDuplicates(subset=['event_id'])

# Discard rows with missing action_country
df_filtered = df_deduplicated.filter(col('action_country').isNotNull())
