from pyspark.sql.functions import col, lower

filtered_df = df.filter(lower(col('headline')).contains('excellent'))
filtered_df.show()
