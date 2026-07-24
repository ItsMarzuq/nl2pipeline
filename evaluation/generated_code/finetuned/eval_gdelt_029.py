from pyspark.sql.functions import col

valid_actor_types = ['ATH', 'REB', 'INS', 'MED', 'ENT', 'HLH', 'BUS', 'REL', 'EDU', 'SCI']

filtered_df = df.filter(
    col('actor_type').isin(valid_actor_types)
)

filtered_df.write.csv('output/valid_actor_types.csv')
