from pyspark.sql.functions import trim, lower

df_cleaned = df.withColumn('product_title', trim(lower(df['product_title'])))
df_cleaned.write.csv('output/processed_products.csv')
