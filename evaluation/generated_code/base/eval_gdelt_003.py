from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when

# Initialize Spark session (assuming standard configuration)
spark = SparkSession.builder \
    .appName("EventFilterPipeline") \
    .getOrCreate()

# Define the input DataFrame assuming it has columns: actor1_class, actor2_class, quad_class
# Replace 'events' with your actual table name if different from default inference or explicit load
df_events = spark.read.format("parquet").load("/path/to/events.parquet") 
# OR use a Cassandra source example below if metadata specifies CQL tables

# Filter logic:
# 1. Either actor is classified as REB (Rebel) or INS (Insurgent) -> col('actor1_class') == 'REB' | col('actor2_class') == 'INS' etc.
#    Note: The prompt says "either actor", meaning at least one of the two actors must be in {REB, INS}.
# 2. Event is marked as violent by quad_class -> col('quad_class') = 'violent'

filtered_df = df_events.filter(
    (col("actor1_class").isin("REB", "INS")) | 
    (col("actor2_class").isin("REB", "INS")) & 
    col("quad_class") == "violent"
)

# Note on operator precedence: The above expression relies on Spark's implicit AND/OR logic.
# To be explicit and safe against ambiguity in natural language interpretation of "either...and":
# Interpretation A: (Actor1 is REB/INS OR Actor2 is REB/INS) AND QuadClass IS violent
# This matches the logical structure usually intended for such queries.

filtered_df = df_events.filter(
    ((col("actor1_class").isin("REB", "INS")) | col("actor2_class").isin("REB", "INS")) & 
    (col("quad_class") == "violent")
)

# Save results to a new table or file if needed, e.g., Parquet output
filtered_df.write.mode("overwrite").parquet("/path/to/output/violent_events.parquet")

spark.stop()
