from pyspark.sql.functions import col

valid_gdelt_records = df.filter((col('actor1_type1') == 'REL') & (col('event_date').isNotNull()))
valid_gdelt_records.show()
