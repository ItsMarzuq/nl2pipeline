from pyspark.sql.functions import col, to_date

valid_df = df.filter(to_date(col('event_date'), 'yyyy-MM-dd').isNotNull())
valid_df.write.csv('output/gdelt_valid_events.csv', header=True)
