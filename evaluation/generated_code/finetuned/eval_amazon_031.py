from pyspark.sql.functions import col, to_bool

# Standardize verified_purchase column to boolean
df_cleaned = df.withColumn('verified_purchase', to_bool(col('verified_purchase')))

# Remove rows with null or invalid values in verified_purchase
df_final = df_cleaned.filter(col('verified_purchase').isNotNull())
