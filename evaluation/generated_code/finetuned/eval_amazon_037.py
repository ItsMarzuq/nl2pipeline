from pyspark.sql.functions import col

# Filter out invalid data
cleaned_df = df.filter(
    (col('review_date').isNotNull()) &
    ((col('star_rating') >= 1) & (col('star_rating') <= 5)) &
    ((col('helpful_votes') >= 0) & (col('helpful_votes') <= 100))
)

# Write the cleaned DataFrame to Parquet format
cleaned_df.write.mode('overwrite').parquet('output/cleaned_reviews.parquet')
