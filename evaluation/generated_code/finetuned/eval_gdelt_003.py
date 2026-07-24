from pyspark.sql.functions import col

filtered_df = df.filter((col('actor1_type1').isin('REB', 'INS')) | (col('quad_class') == 'VIO'))
filtered_df.show()
