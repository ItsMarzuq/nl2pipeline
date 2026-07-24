from pyspark.sql.functions import col

filtered_df = df.filter((col('total_votes') > 0) & (col('helpful_votes') / col('total_votes') >= 0.8))
filtered_df.show()
