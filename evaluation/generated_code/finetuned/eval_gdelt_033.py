from pyspark.sql.functions import col

valid_quad_classes = ['RENTAL', 'INCIDENT', 'TRAFFIC']

df_filtered = df.filter(
    (col('quad_class').isin(valid_quad_classes)) & 
    (col('event_id').isNotNull())
)

df_filtered.write.csv('output/filtered_data.csv')
