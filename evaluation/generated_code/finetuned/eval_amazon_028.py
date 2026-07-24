from pyspark.sql.functions import col

# Filter out records with negative votes or invalid vote counts
df_filtered = df.filter(
    (col('helpful_votes') >= 0) & 
    (col('total_votes') >= 0) & 
    (col('helpful_votes') <= col('total_votes'))
)
