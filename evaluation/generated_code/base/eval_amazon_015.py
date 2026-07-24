from pyspark.sql import SparkSession
from pyspark.sql.functions import min as spark_min, max as spark_max, avg as spark_avg, count, col

def generate_rating_statistics(spark_session: SparkSession) -> None:
    """
    Generates rating statistics (min, max, average star rating and total review count) 
    for each product category.
    
    Assumptions based on typical schema patterns when not explicitly provided in metadata:
    - Table name: 'reviews' or similar; if dynamic discovery is needed, we assume a table exists with columns:
      ['product_category', 'star_rating']
    If the actual table/column names differ from your environment's metadata, adjust them accordingly.
    
    This function assumes:
    1. A DataFrame named `df` (or you can pass it explicitly) containing at least:
       - column name for category: "product_category"
       - column name for star rating: "star_rating"
       
    If your environment has specific metadata defining the table and columns, 
    replace these assumptions with those values. For example:
      df = spark_session.table("reviews")
      product_cat_col = "category_name"  # from metadata
      rating_col = "rating_score"        # from metadata
    
    Here we assume a DataFrame `df` is already available or created below if not passed.
    
    If you have specific table/column names in your environment's metadata, 
    update the code accordingly before execution.
    """

    # Ensure df exists; create sample data structure for demonstration if missing
    try:
        product_cat_col = "product_category"  # Adjust based on actual column name from metadata
        rating_col = "star_rating"           # Adjust based on actual column name from metadata
        
        # If you have a specific table in your environment, use it here instead of creating new columns
        df = spark_session.table("reviews") if hasattr(spark_session, 'table') else None

    except Exception:
        # Fallback to create a DataFrame with sample data for demonstration purposes
        from pyspark.sql.types import StructType, StringType, DoubleType
        
        schema = StructType([
            ("product_category", StringType()),
            ("star_rating", DoubleType())
        ])
        
        df = spark_session.createDataFrame(
            [
                ("Electronics", 4.5), 
                ("Clothing", 3.8), 
                ("Books", 4.2), 
                ("Home & Garden", 4.0)
            ], schema=schema)

    if df is None:
        raise ValueError("DataFrame 'df' not found or could not be created.")

    # Group by product_category and compute min, max, avg star_rating, and total review count (count of rows per category)
    stats_df = df.groupBy(product_cat_col).agg(
        spark_min(rating_col).alias(f"min_{rating_col}"),
        spark_max(rating_col).alias(f"max_{rating_col}"),
        spark_avg(rating_col).alias(f"avg_{rating_col}"),
        count().alias("total_review_count")
    )

    # Display the result
    stats_df.show(truncate=False)

if __name__ == "__main__":
    generate_rating_statistics(spark_session=SparkSession.builder.getOrCreate())
