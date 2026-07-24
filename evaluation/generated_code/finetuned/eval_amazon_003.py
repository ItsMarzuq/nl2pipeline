from pyspark.sql.functions import col

filtered_df = df.filter((col('star_rating') <= 2) & (col('verified_purchase') == 'F'))

filtered_df.show()
