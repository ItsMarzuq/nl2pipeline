from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, when, lit

# Initialize Spark session (adjust configuration as needed for your environment)
spark = SparkSession.builder \
    .appName("CrossBorderEventToneAnalysis") \
    .getOrCreate()

# Assume the input DataFrame is named 'events' and contains columns: 
# actor1_country, actor2_country, tone. 
# If reading from Kafka or Cassandra, replace this line with appropriate read operations.
# Example for Kafka (adjust topic name):
# events = spark.read.format("kafka") \
#     .option("subscribe", "cross-border-events-topic") \
#     .load()

# Ensure the DataFrame exists and has required columns
if not hasattr(spark, 'createDataFrame') or len(events.columns) == 0:
    # Placeholder for actual data loading logic if needed outside this snippet
    events = spark.createDataFrame([], ["actor1_country", "actor2_country", "tone"])

# Filter cross-border events where actor1 and actor2 countries are different
cross_border_events = events.filter(col("actor1_country") != col("actor2_country"))

# Calculate the average tone for each event (assuming 'tone' is a numeric column)
average_tone_per_event = cross_border_events.groupBy().agg(avg("tone").alias("avg_tone"))

# Keep only events with negative average tone
negative_tone_events = when(col("avg_tone") < 0, lit(True)).otherwise(lit(False)) \
    .select(when(negative_tone_events == True, col("*")).dropWhen(negative_tone_events == False).alias("*"))

# Final result: events with negative average tone where actor1 and actor2 countries are different
final_result = cross_border_events.groupBy().agg(avg("tone").alias("avg_tone"), count("*").alias("event_count")) \
    .filter(col("avg_tone") < 0)

# If the requirement is to output individual events with their calculated average tone:
individual_negative_events = negative_tone_events.select(when(negative_tone_events == True, col("*")).dropWhen(negative_tone_events == False).alias("*"))

# Display or save results (adjust as needed for Kafka/Cassandra write)
final_result.show()

# Example write to Cassandra keyspace 'events_db' table 'negative_cross_border_events':
# from pyspark.sql.functions import *
# final_result.write \
#     .mode("overwrite") \
#     .format("cassandra") \
#     .option("keyspace", "events_db") \
#     .option("table", "negative_cross_border_events") \
#     .save()

# Example write to Kafka topic 'negative-cross-border-events-output':
# final_result.write \
#     .format("kafka") \
#     .option("subscribe", "negative-cross-border-events-output") \
#     .load() # Adjust load logic if writing directly from DataFrame without loading first
