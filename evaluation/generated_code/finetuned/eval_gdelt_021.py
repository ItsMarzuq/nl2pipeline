from pyspark.sql import Spark
from pyspark.sql.functions import col, lag, when

# Calculate weekly counts
weekly_counts = df.groupBy('publish_date').count()

# Identify weeks with increased volume
increased_volume_weeks = weekly_counts.withColumn(
    'previous_count',
    lag(col('count'), 1).over(order_by='publish_date')
) \
  .filter(when(col('previous_count').isNotNull(), col('count') > col('previous_count')).otherwise(False))

# Output the result
increased_volume_weeks.select('publish_date', 'count').show()
