from pyspark.sql.functions import col

# Filter for verified purchases and 5-star ratings
df_verified_5_star = df.filter((col('verified_purchase') == 'Y') & (col('star_rating') == 5))

# Write the result to Parquet format
df_verified_5_star.write.parquet('output/verified_amazon_reviews_5_star.parquet')
