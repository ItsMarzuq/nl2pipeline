from pyspark.sql.functions import col

valid_reviews = df.filter(
    (col('product_title').isNotNull() & col('product_title') != '') &
    ((col('star_rating') >= 1) & (col('star_rating') <= 5)) &
    (col('helpful_votes') <= col('total_votes'))
)

valid_reviews.write.csv('output/valid_reviews.csv', header=True)
