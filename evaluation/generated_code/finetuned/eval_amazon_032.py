from pyspark.sql.functions import trim, col, count

# Trim whitespace from text columns
df_cleaned = df.withColumn('review_title', trim(col('review_title'))) \
               .withColumn('review_body', trim(col('review_body')))

# Validate star ratings (ensure they are between 1 and 5)
df_validated = df_cleaned.filter((col('star_rating') >= 1) & (col('star_rating') <= 5))

# Check vote counts (ensure they are non-negative)
df_checked = df_validated.filter(col('helpful_votes') >= 0)

# Remove duplicate review IDs, keeping the first occurrence
df_unique = df_checked.dropDuplicates(subset=['review_id'])

# Save the cleaned data to Cassandra
df_unique.write \
    .format('org.apache.spark.sql.cassandra') \
    .options(table='cleaned_reviews', keyspace='your_keyspace_name') \
    .mode('overwrite') \
    .save()
