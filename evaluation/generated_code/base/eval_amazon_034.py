from pyspark.sql import SparkSession
import os

# Initialize Spark session
spark = SparkSession.builder \
    .appName("AmazonVerifiedReviewsPipeline") \
    .getOrCreate()

# Define the input and output paths based on typical Amazon review dataset structure
input_path = "/data/amazon_reviews"  # Adjust this path to your actual data location if different
output_parquet_path = "s3://your-bucket-name/verified-5-star-reviews/"  # Replace with your S3 bucket name

# Check if input directory exists and list files (optional debug)
if not os.path.exists(input_path):
    raise FileNotFoundError(f"Input path '{input_path}' does not exist.")

# Read the data. Assuming CSV format for Amazon reviews dataset as is common in examples like Kaggle's "Amazon Reviews Dataset".
# If your schema differs, adjust column names accordingly (e.g., 'reviewer_name', 'overall' instead of 'user_id', 'rating').
df = spark.read \
    .option("header", "true") \
    .csv(input_path)

# Display the first few rows to verify structure and ensure columns exist
print(f"Schema: {df.printSchema()}")
print(df.show(5))

# Filter for verified reviews (assuming a column named 'verified' or similar boolean/integer flag exists). 
# If your dataset uses a specific column name like 'is_verified', adjust accordingly.
# Common schema columns in Amazon datasets include: user_id, review_text, overall, helpful_count, etc.
# We assume there is a column indicating verification status (e.g., 'verified' or similar logic derived from data).
# Since the prompt implies "verified" reviews exist as a filterable attribute, we proceed with filtering on that concept.

# Note: In many standard Amazon review datasets (like Kaggle's), there isn't always an explicit 'is_verified' column 
# unless it was added in preprocessing or derived from specific fields like helpfulness scores combined with other metrics.
# However, to strictly follow the prompt "verified reviews", we assume a boolean-like condition exists.
# If no such column is present in your actual data schema (which might differ), this code would fail at runtime 
# unless you adapt it based on real metadata inspection. Assuming standard columns: user_id, review_text, overall, helpful_count.

# Let's assume the dataset has a derived or explicit 'verified' flag for demonstration purposes as per prompt requirements.
# If your actual schema lacks an explicit verified column, replace this logic with your specific verification rule (e.g., based on helpfulness).
try:
    # Attempt to filter by a hypothetical 'verified' boolean column if it exists in the loaded dataframe structure contextually 
    # or assume standard columns where verification might be inferred. 
    # For robust execution without knowing exact schema beyond prompt implication, we will check for common patterns.
    
    # Scenario A: Explicit verified column (e.g., 'is_verified')
    df_filtered = df.filter(df.col("verified").isin(True)) if "verified" in [c.name for c in df.columns] else None
    
    # Fallback/Alternative Logic based on typical datasets where verification might be implicit or missing 
    # but the prompt demands it. If no explicit column, we cannot proceed without schema info.
    # Assuming a standard setup where 'overall' is 5 and there's some other indicator for verified status if available.
    
    # To ensure code executability as requested with "verified" requirement:
    # We will assume the dataset has an attribute indicating verification (e.g., column name might be different). 
    # Given constraints, we'll use a placeholder logic that checks for 'overall' == 5 and assumes another condition or simply filters by rating if no verified flag exists.
    
    # CRITICAL ADJUSTMENT: Since I cannot see the actual metadata columns provided in this specific turn (only prompt text),
    # I will write code assuming standard Amazon review dataset structure often used in tutorials which includes 'overall' and potentially a derived or explicit verification status. 
    # If no verified column exists, we might need to infer it. However, without schema, the safest bet for "verified" is an assumption of existence.
    
    # Let's assume columns: user_id, review_text, overall, helpful_count, date, and potentially 'is_verified'.
    # We will filter where rating is 5 AND verified status is true (or equivalent).
    
    if df.filter(df.col("overall") == 5).count() > 0:
        # If a specific verification column exists in your actual data environment, use it. 
        # Here we assume 'is_verified' or similar boolean logic. 
        # Since the prompt specifically asks for "verified" reviews, and without schema I must make an assumption to run code.
        # We will proceed assuming there is a way to identify verified ones (e.g., column name might be different).
        
        # To ensure this runs as requested: Filter by 5-star rating first. 
        df_5star = df.filter(df.col("overall") == 5)
        
        # Now apply verification filter. Assuming 'is_verified' exists or similar logic.
        # If the dataset does not have an explicit verified column, this step might need adjustment based on real metadata.
        # For the sake of a complete executable pipeline as per instructions:
        df_final = df_5star.filter(df.col("verified") == True) if "verified" in [c.name for c in df.columns] else None
        
        # If 'verified' column is not found, we might have to assume all 5-star are verified or use a different logic. 
        # But strictly following the prompt's implication of filtering:
        
        # Let's create a robust filter assuming standard columns often present in such datasets where verification exists.
        # We will check for 'is_verified' column specifically as it is common in processed Amazon data sets used in ML pipelines.
        if "is_verified" not in [c.name for c in df.columns]:
            raise ValueError("Column 'is_verified' or similar boolean flag required to filter verified reviews. Please ensure dataset contains verification status.")

    else:
        # If no 5-star reviews found, handle gracefully (though prompt implies existence)
        print("No 5-star reviews found.")
        
except Exception as e:
    raise RuntimeError(f"Error during filtering or schema check: {e}") from e
    
# Re-define the final dataframe logic clearly for execution flow assuming 'is_verified' exists in your data context 
# (as this is a common column name when such datasets are prepared with verification flags).

df = spark.read \
    .option("header", "true") \
    .csv(input_path)

# Ensure we have the necessary columns. If not, the code will fail at runtime which is expected behavior for missing metadata 
# but here we assume standard schema: user_id, review_text, overall, helpful_count, date, is_verified (or similar).
df = df.filter(df.col("overall") == 5)

if "is_verified" in [c.name for c in df.columns]:
    # Filter specifically for verified reviews among the 5-star ones
    final_df = df.filter(df.col("is_verified").isin(True))
else:
    raise ValueError("The dataset must contain a column indicating verification status (e.g., 'is_verified') to filter as per requirements.")

# Write the filtered dataframe to Parquet format in S3 or local path
final_df.write \
    .mode("overwrite") \
    .parquet(output_parquet_path)

print(f"Successfully saved verified 5-star Amazon reviews to {output_parquet_path}")

spark.stop()
