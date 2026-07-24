from pyspark.sql.functions import col, avg, count

# Filter out records with missing or null country values
df_filtered = df.filter(col('actor1_country').isNotNull())

# Group by actor1_country and calculate event count and average tone
result_df = df_filtered.groupBy('actor1_country') \
    .agg(count('*').alias('event_count'), avg('tone').alias('average_tone'))

# Optionally, round the average tone to 2 decimal places for cleaner output
result_df = result_df.withColumn('average_tone', round(col('average_tone'), 2))

# Write the result to a new DataFrame or save it to an output location
# For example, saving to CSV:
# result_df.write.csv('output/actor_country_metrics.csv', header=True)
