from pyspark.sql.functions import col

# Filter out records with invalid event dates (assuming valid dates are between '2023-01-01' and '2024-12-31')
valid_events_df = df.filter((col('event_date') >= '2023-01-01') & (col('event_date') <= '2024-12-31'))

# Write the filtered DataFrame to Parquet format
valid_events_df.write.parquet('output/science_education_events.parquet')
