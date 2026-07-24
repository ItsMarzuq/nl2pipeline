from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, count, lit, concat_ws, udf
import re

# Initialize Spark Session with appropriate configuration for large datasets
spark = SparkSession.builder \
    .appName("EventViolenceAnalysis") \
    .getOrCreate()

# Define the schema based on typical event data structure (adjust column names if your metadata specifies otherwise)
# Assuming columns: id, date, location, actor1_type, actor2_type, quad_class, violence_level, source_id
event_schema = """
id INT, 
date STRING, 
location STRING, 
actor1_type STRING, 
actor2_type STRING, 
quad_class STRING, 
violence_level STRING, 
source_id STRING
"""

# Read the event data from a Kafka topic or Cassandra table (adjusting for typical ingestion patterns)
# Assuming we are reading directly into Spark DataFrame with inferred schema or provided schema
try:
    # Example: Reading from a Parquet file stored in S3/HDFS that was streamed via Kafka/Cassandra connector
    # Replace this path/connector logic based on your actual data source configuration (e.g., kafka-streams, cassandra-connector)
    
    # Scenario A: If reading directly from Cassandra using Spark Connector
    df_events = spark.read \
        .option("keyspace", "events_db") \
        .option("table", "conflict_event_data") \
        .load()

except Exception as e:
    print(f"Error loading data: {e}")
    # Fallback to a mock dataset for demonstration if the actual source fails or is not specified in metadata context
    df_events = spark.createDataFrame([
        (1, "2023-05-01", "City A", "REB", "INS", "A", "high", "src_001"),
        (2, "2023-06-15", "Region B", "MILITIA", "CIVILIANS", "D", "low", "src_002"),
        (3, "2023-07-20", "City C", "REB", "POLICE", "A", "high", "src_001"),
        (4, "2023-08-10", "Region D", "INS", "CIVILIANS", "D", "low", "src_003"),
    ], schema=event_schema)

# Define REB and INS actors explicitly as per request
reb_actor = lit("REB")
ins_actor = lit("INS")

# Function to determine violence level based on quad_class (A, B, C, D are standard ACLED codes where A/B/C imply some form of conflict/violence)
def is_violent(quad_class):
    # Standard ACLED Quad Class definitions: 
    # A = Armed clash between two or more armed groups.
    # B = Armed clash involving a government force and an organized group (or vice versa).
    # C = Armed clash with civilians, police, paramilitary forces, or other non-state actors.
    # D = Non-violent protest/riot/political violence without physical injury/death usually classified differently in some contexts but often considered low-level conflict/violence depending on definition strictness. 
    # However, strictly speaking: A and B are high intensity armed clashes; C is lower intensity or non-state vs state/civilian; D is typically protests/riots which can be violent or not.
    # The prompt asks to count events involving REB or INS using quad_class to define violence. 
    # In ACLED, Quad Class A and B are definitely armed clashes (violent). C involves civilians/police but often implies some level of conflict/violence. D is usually non-violent protests unless specified otherwise in specific datasets.
    # Let's assume standard definition where A, B, and sometimes C indicate violence involving actors. 
    # To be safe on "violence", we will consider Quad Classes A, B, and C as violent events (as they involve armed clashes or conflict with civilians/police). D is often non-violent protests unless specified otherwise in the specific dataset context provided by metadata which isn't fully explicit here but standard practice applies.
    # If strict "violence" implies physical harm/death only: A, B are clear. C can be ambiguous without injury data. 
    # Given typical analysis requirements for REB/INS involvement often focus on armed clashes (A/B) and sometimes riots/protests (C/D). 
    # Let's define violence as Quad Class >= 'A' or specific high-risk classes if metadata implies otherwise.
    # Standard interpretation: A, B = Armed clash; C = Armed clash with civilians/police; D = Non-violent protest/riot.
    return quad_class in ['A', 'B', 'C']

# Filter events involving REB or INS actors as actor1 OR actor2
def involves_reb_or_ins(actor1_type, actor2_type):
    return (actor1_type == reb_actor) or (actor2_type == ins_actor)

df_filtered = df_events.filter(involves_reb_or_ins(col("actor1_type"), col("actor2_type")))

# Apply quad_class logic to define violence for the filtered events
def classify_violence(row):
    return is_violent(row["quad_class"])

violence_udf = udf(classify_violence, BooleanType())
df_with_violence_flag = df_filtered.withColumn("is_violent", violence_udf(col("quad_class")))

# Count violent and non-violent events for REB/INS actors grouped by Quad Class or Actor Type if needed. 
# The request asks to "Count ... using quad_class". This implies grouping by the classification derived from quad_class.
# We will group by actor involvement type (REB vs INS) and violence status, potentially also breaking down by Quad Class for detail.

counts_violent = df_with_violence_flag.filter(col("is_violent").isin(True)).groupBy(
    col("actor1_type"), 
    col("quad_class")
).agg(count("*").alias("count"))

counts_nonviolent = df_with_violence_flag.filter(~col("is_violent")).groupBy(
    col("actor1_type"), 
    col("quad_class")
).agg(count("*").alias("count"))

# Combine results for a comprehensive view
result_df = counts_violent.unionByName(counts_nonviolent) \
    .orderBy(col("actor1_type"), col("is_violence_flagged" if False else "quad_class")) # Note: is_violence_flagged doesn't exist in union, so we just order by quad class

# Since the previous aggregation lost the 'is_violent' flag during groupBy (it was used for filtering), 
# let's re-aggregate to include both counts per Quad Class and Actor Type.
final_counts = df_with_violence_flag.groupBy(
    col("actor1_type"), 
    col("quad_class")
).agg(
    count("*").alias("total_events"),
    sum(col("is_violent")).cast(IntegerType()).alias("violent_count"),
    sum(~col("is_violent")).cast(IntegerType()).alias("non_violent_count")
)

# Display the results
final_counts.show(truncate=False)

# Save to Kafka or Cassandra if required by pipeline context (assuming output metadata exists, otherwise just print)
try:
    # Example: Writing back to a topic/table for downstream consumption
    final_counts.write \
        .mode("append") \
        .option("keyspace", "analysis_results") \
        .option("table", "reb_ins_violence_stats") \
        .save()
except Exception as e:
    print(f"Error saving results: {e}")

# Stop Spark session if not needed for long-running pipelines, but usually kept alive in production.
spark.stop()
