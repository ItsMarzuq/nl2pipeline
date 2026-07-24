from pyspark.sql.functions import col

filtered_df = df.filter(col('helpful_votes') > 50)
filtered_df.write.parquet('output/filtered_reviews.parquet')
