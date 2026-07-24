from pyspark.sql.functions import avg

# Calculate the average star rating per product category
df.groupBy('product_category').agg(avg('star_rating').alias('average_star_rating')).show()
