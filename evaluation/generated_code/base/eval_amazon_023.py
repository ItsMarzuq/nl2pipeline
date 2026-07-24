from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, udf, lower
import re

# Initialize Spark session (adjust configuration as needed)
spark = SparkSession.builder \
    .appName("SentimentLabelPipeline") \
    .getOrCreate()

def sentiment_label_udf(text: str):
    """
    UDF to assign sentiment label based on text content.
    
    Logic:
    - Positive keywords (case-insensitive, word boundaries): great, love, excellent
    - Negative keywords (case-insensitive, word boundaries): broken, disappointed, terrible
    - Otherwise: Neutral
    
    Returns 'positive', 'negative', or 'neutral' as a string.
    """
    text_lower = str(text).lower()
    
    # Check for positive indicators first to avoid partial matches overriding negatives if needed, 
    # but per requirements we check specific lists. If both exist, priority can be defined; 
    # here we assume mutual exclusivity or prioritize negative as it's often more critical in sentiment analysis context.
    # However, the prompt implies simple categorization: positive for great/love/excellent, negative for broken/disappointed/terrible.
    
    if re.search(r'\b(great|love|excellent)\b', text_lower):
        return 'positive'
    elif re.search(r'\b(broken|disappointed|terrible)\b', text_lower):
        return 'negative'
    else:
        return 'neutral'

# Assuming input DataFrame `df` exists with a column named "text" containing the review strings.
# If your schema differs (e.g., column name is different), adjust accordingly.
if df is None or not hasattr(df, 'columns') or 'text' not in [c.name for c in df.columns]:
    raise ValueError("Input DataFrame must exist and contain a column named 'text'.")

# Apply the sentiment label UDF to create a new column "sentiment_label"
df_with_labels = df.withColumn(
    "sentiment_label", 
    udf(sentiment_label_udf, StringType())
)

# Count occurrences of each sentiment label
label_counts = df_with_labels.groupBy("sentiment_label").count().orderBy(col("sentiment_label"))

# Display the results (optional for verification in notebook or local run)
label_counts.show(truncate=False)

# Stop Spark session if running locally and not in a cluster environment requiring persistence
if spark.sparkContext._jvm == None: # Simple check to avoid stopping on clusters, but typically we don't stop unless instructed. 
    pass 

# Final output is the DataFrame `label_counts` containing counts per sentiment label.
