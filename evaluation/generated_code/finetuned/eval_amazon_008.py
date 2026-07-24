from pyspark.sql.functions import col, count

# Filter for low-rated reviews (1 or 2 stars) with more than 20 total votes
df_filtered = df.filter((col('star_rating') == 1) | (col('star_rating') == 2)) \
    .withColumn('total_votes', col('helpful_votes').alias('total_votes')) \
    .filter(col('total_votes') > 20)

# Order by helpful votes from highest to lowest
df_sorted = df_filtered.orderBy(col('total_votes').desc())

# Write the result to a new DataFrame or save it as needed
df_sorted.write.csv('output/low_rated_reviews.csv', header=True)
