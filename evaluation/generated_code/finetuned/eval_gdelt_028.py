from pyspark.sql.functions import upper, trim

df_cleaned = df.withColumn('actor1_type1', upper(trim(df['actor1_type1']))) \
               .withColumn('actor2_type1', upper(trim(df['actor2_type1'])))

df_cleaned.write.csv('output/standardized_data.csv')
