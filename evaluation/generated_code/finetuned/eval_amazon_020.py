from pyspark.sql.functions import col, avg

# Filter reviews mentioning 'excellent' and calculate the average star rating
result_df = df.filter(col('review_body').contains('excellent')).select(avg('star_rating').alias('average_star_rating'))

# Write the result to a new DataFrame or output format as needed
result_df.write.csv('output/excellent_reviews_average_rating.csv', header=True)
