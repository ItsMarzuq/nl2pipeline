from pyspark.sql.functions import col

valid_df = df.filter((col('star_rating') >= 1) & (col('star_rating') <= 5))
valid_df.write.csv('output/valid_reviews.csv', header=True)
