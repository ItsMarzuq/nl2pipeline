from pyspark.sql.functions import col

filtered_df = df.filter((col('verified_purchase') == 'Y') & (col('star_rating') >= 4))
filtered_df.show()
