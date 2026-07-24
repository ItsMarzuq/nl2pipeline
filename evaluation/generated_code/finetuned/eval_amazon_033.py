from pyspark.sql.functions import col, when

# Count missing product IDs
missing_product_ids_count = df.filter(col('product_id').is_null()).count()

# Count invalid ratings (outside 1-5 range)
invalid_ratings_count = df.filter((col('star_rating') < 1) | (col('star_rating') > 5)).count()

# Count invalid dates (before 2023-01-01 or after 2024-12-31)
invalid_dates_count = df.filter(
    col('review_date') < '2023-01-01' | col('review_date') > '2024-12-31'
).count()

# Count impossible helpful_vote totals (outside 0-5 range)
impossible_helpful_votes_count = df.filter((col('helpful_votes') < 0) | (col('helpful_votes') > 5)).count()

# Create a DataFrame with the quality metrics
quality_summary_df = df.select(
    missing_product_ids_count.alias('missing_product_id_count'),
    invalid_ratings_count.alias('invalid_rating_count'),
    invalid_dates_count.alias('invalid_date_count'),
    impossible_helpful_votes_count.alias('impossible_helpful_vote_count')
)

# Write the quality summary to Cassandra
quality_summary_df.write \
    .format('org.apache.spark.sql.cassandra') \
    .options(table='data_quality_metrics', keyspace='your_keyspace_name') \
    .mode('append') \
    .save()
