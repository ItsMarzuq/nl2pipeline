from pyspark.sql.functions import col

valid_dates_df = df.withColumn('review_date', col('review_date').cast('date'))
valid_dates_df.filter(col('review_date').isNotNull())
