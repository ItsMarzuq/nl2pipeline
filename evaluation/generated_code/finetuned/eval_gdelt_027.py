from pyspark.sql.functions import col

df_filtered = df.filter((col('actor1_type1').isNotNull()) | (col('actor2_type1').isNotNull()))
df_filtered.show()
