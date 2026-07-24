from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = SparkSession.builder.appName('CrimeDataProcessing').getOrCreate()

df = spark.read.csv('data/crime_sample.csv', header=True)

filtered_df = df.filter(col('quad_class') == 'REB' | col('quad_class') == 'INS')
classified_df = filtered_df.withColumn('classification', 
    when(col('quad_class') == 'REB', 'violent').otherwise('non-violent'))

classified_df.write.parquet('outputs/crime_classification.parquet')
