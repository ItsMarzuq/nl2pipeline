from pyspark.sql.functions import dayofweek

# Filter for weekend events (Saturday and Sunday)
df_weekend_events = df.filter(dayofweek('event_date').isin(6, 7))

# Write the result to a new DataFrame or output format as needed
df_weekend_events.write.csv('output/entertainment_weekend_events.csv')
