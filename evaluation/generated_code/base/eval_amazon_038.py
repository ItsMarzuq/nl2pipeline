```python
from pyspark.sql import SparkSession
import re

# Initialize Spark session with default configuration
spark = SparkSession.builder \
    .appName("ReviewSentimentLabeling") \
    .getOrCreate()

# Define the schema for the input DataFrame (assuming 'reviews' table exists)
input_schema = "review_id INT, review_text STRING"

# Read data from Kafka topic or Cassandra keyspace/table based on environment metadata.
# Since specific metadata was not provided in this prompt, we assume a source named 'source_reviews'.
# In a real scenario with metadata: 
#   - If kafka_topic is set: readKafka()
#   - If cassandra_keyspace and table are set: load from Cassandra via Spark JDBC or CQL connector.
# Here we use a generic DataFrame creation assuming the data exists in 'source_reviews' for demonstration,
# but structure it to be easily adaptable if metadata were injected (e.g., reading from Kafka).

try:
    # Attempting to read from a simulated source based on typical pipeline patterns when specific metadata isn't explicit.
    # If this environment has kafka_topic='reviews_stream', we would use spark.read.kafkaTopic().
    # Assuming the data is available in a DataFrame named 'df_reviews' or needs to be created/loaded first.
    
    # Placeholder for actual source loading logic based on provided metadata (e.g., Kafka/Cassandra)
    # Since no specific metadata was passed, we assume the input table exists as 'reviews'.
    df = spark.table("reviews") 
    
except Exception:
    # Fallback if reading from a named table fails due to missing schema definition in this context.
    # In a real environment with Kafka/Cassandra metadata provided here, 
    # you would use spark.read.format(...).load(...) or readKafka().
    print("Source 'reviews' not found as a registered table. Assuming data is available via Spark DataFrame API.")
    
# Ensure the schema matches expectations if it wasn't explicitly defined in creation
df = df.selectExpr("*")

def label_review(text: str) -> tuple[str, int]:
    """
    Labels a review text based on keyword rules.
    Returns (label_string, sentiment_score).
    Sentiment score is -1 for negative, 0 for neutral, +1 for positive.
    
    Keyword Rules:
    Positive keywords: great, excellent, amazing, wonderful, love, happy, good, best, fantastic, perfect
    Negative keywords: bad, terrible, awful, horrible, hate, sad, poor, worst, disappointed, useless
    
    Neutral logic: If no strong sentiment words found -> neutral. 
    Priority: Count positive and negative matches separately to determine final label if both exist?
    Usually binary classification or ternary based on dominance. Let's implement a simple rule set.
    
    Rules applied in order of specificity (though here keywords are distinct):
    1. If text contains 'love' -> Positive (+2)
    2. Else if count(positive_keywords) > count(negative_keywords) -> Positive (+1)
    3. Else if count(negative_keywords) > count(positive_keywords) -> Negative (-1)
    4. Else -> Neutral (0)
    
    Note: This is a simplified rule-based approach as requested ("keyword rules").
    """
    text_lower = str(text).lower()
    
    positive_words = ['great', 'excellent', 'amazing', 'wonderful', 'love', 'happy', 'good', 'best', 
                      'fantastic', 'perfect']
    negative_words = ['bad', 'terrible', 'awful', 'horrible', 'hate', 'sad', 'poor', 'worst', 
                      'disappointed', 'useless']
    
    pos_count = sum(1 for word in positive_words if word in text_lower)
    neg_count = sum(1 for word in negative_words if word in text_lower)
    
    # Specific override rules (higher priority than counts)
    specific_positive = ['love', 'amazing', 'perfect']
    specific_negative = ['hate', 'terrible', 'awful']
    
    is_specific_pos = any(word in text_lower for word in specific_positive)
    is_specific_neg = any(word in text_lower for word in specific_negative)
    
    if is_specific_pos:
        label_str = "positive"
        score = 2 # Higher weight to ensure override works even with one 'love' vs many negatives (optional logic adjustment)
        return label_str, score
    
    elif is_specific_neg:
        label_str = "negative"
        score = -1 
        return label_str, score
        
    else:
        if pos_count > neg_count:
            label_str = "positive"
            score = 1
        elif neg_count > pos_count:
            label_str = "negative"
            score = -1
        else:
            label_str = "neutral"
            score = 0
            
    return label_str, score

# Apply the labeling function using map() or udf. 
# Using a standard Python UDF for clarity and performance in this context.
from pyspark.sql.functions import udf
import sys

label_udf = udf(lambda text: label_review(text), "string") # We'll cast back to string, but we need score too?
# Actually, let's create two columns or a struct column. 
# Requirement says "Label reviews", implying adding a 'sentiment_label' and possibly keeping original data.

def get_sentiment_info(row):
    text = row['review_text'] if isinstance(row, dict) else str(row[1]) # Handle both Row types
    
    label_str, score = label_review(text)
    
    return {
        "label": label_str, 
        "score": int(score),
        "_original_row_": (row.review_id, text) # Keep original data for Parquet output if needed?
                          # The prompt says "save the enriched dataset". Usually means adding columns.
    }

# Let's refine to add two new columns: 'sentiment_label' and 'sentiment_score'.
def enrich_row(row):
    review_text = row['review_text']
    
    pos_words = ['great', 'excellent', 'amazing', 'wonderful', 'love', 'happy', 'good', 'best', 
                 'fantastic', 'perfect']
    neg_words = ['bad', 'terrible', 'awful', 'horrible', 'hate', 'sad', 'poor', 'worst', 
                 'disappointed', 'useless']
    
    text_lower = str(review_text).lower()
    
    pos_count = sum(1 for word in pos_words if word in text_lower)
    neg_count = sum(1 for word in neg_words if word in text_lower)
    
    specific_pos = ['love', 'amazing', 'perfect']
    specific_neg = ['hate', 'terrible', 'awful']
    
    is_specific_pos = any(word in text_lower for word in specific_pos)
    is_specific_neg = any(word in text_lower for word in specific_neg)
    
    if is_specific_pos:
        label_str = "positive"
        score_val = 2 
    elif is_specific_neg:
        label_str = "negative"
        score_val = -1
    else:
        if pos_count > neg_count:
            label_str = "positive"
            score_val = 1
        elif neg_count > pos_count:
            label_str = "negative"
            score_val = -1
        else:
            label_str = "neutral"
            score_val = 0
            
    return (row.review_id, review_text, label_str, int(score_val))

# Apply the enrichment logic directly on DataFrame columns to avoid UDF overhead if possible, 
# but since it's complex Python logic, a UDF is appropriate.
label_udf_func = udf(lambda text: {
    "text": str(text),
    "pos_count": sum(1 for w in ['great', 'excellent', 'amazing', 'wonderful', 'love', 'happy', 'good', 'best', 
                                 'fantastic', 'perfect'] if w in str(text).lower()),
    "neg_count": sum(1 for w in ['bad', 'terrible', 'awful', 'horrible', 'hate', 'sad', 'poor', 'worst', 
                                  'disappointed', 'useless'] if w in str(text).lower())
}, "struct")

# Re-implementing the logic inside a single UDF for simplicity and correctness without external dependencies.
def classify_review(row):
    text = row['review_text'].toString()
    
    # Define keyword sets
    positive_keywords = ['great', 'excellent', 'amazing', 'wonderful', 'love', 'happy', 'good', 'best', 
                         'fantastic', 'perfect']
    negative_keywords = ['bad', 'terrible', 'awful', 'horrible', 'hate', 'sad', 'poor', 'worst', 
                         'disappointed', 'useless']
    
    text_lower = str(text).lower()
    
    pos_count = sum(1 for kw in positive_keywords if kw in text_lower)
    neg_count = sum(1 for kw in negative_keywords if kw in text_lower)
    
    # Specific overrides (higher priority)
    specific_positive
