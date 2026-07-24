from pyspark.sql import SparkSession
from datetime import date
import re

def create_quality_report(spark):
    """
    Generates a comprehensive data quality report for the 'global_events' dataset.
    
    Checks:
    1. Invalid dates in the 'event_date' column (must be valid ISO format YYYY-MM-DD).
    2. Unknown actor types ('actor_type') not present in ['human', 'organization'].
    3. Missing country codes ('country_code').
    4. Duplicate global_event_id values.

    Returns: A DataFrame containing quality metrics per row or aggregated counts depending on implementation choice.
    Here we return a summary of issues found and potentially flagged rows if needed, 
    but the primary output is aggregate statistics as requested by "counting".
    
    Note: The input table name 'global_events' is inferred from context (common naming convention).
    If the actual schema differs significantly, adjust column names accordingly.
    """

    # Initialize Spark session if not already done externally
    spark_session = spark
    
    try:
        # Read the global_events dataset assuming it exists in a DataFrame named 'global_events'
        df_global_events = spark_session.table("global_events")
        
        # Ensure all columns exist; otherwise, raise an error or handle gracefully. 
        # Assuming standard schema based on requirements: event_date (string), actor_type (string), country_code (string), global_event_id (long/int)

        # 1. Check for invalid dates in 'event_date'
        # Valid format expected: YYYY-MM-DD
        def is_valid_date(date_str):
            if not date_str or len(date_str.strip()) != 10:
                return False
            pattern = r'^\d{4}-\d{2}-\d{2}$'
            match = re.match(pattern, date_str)
            if not match:
                return False
            
            try:
                year, month, day = map(int, date_str.split('-'))
                # Check for valid calendar dates (e.g., Feb 30th is invalid)
                from datetime import datetime
                datetime.strptime(date_str, '%Y-%m-%d')
                return True
            except ValueError:
                return False

        def get_invalid_date_count(df):
            """Counts rows with invalid event_date."""
            # Filter out nulls and non-matching patterns first to count them as invalid
            df_clean = df.filter("event_date IS NOT NULL")
            
            # Count total valid dates (optional for context) or just return the count of invalid ones directly.
            # We'll create a boolean flag 'is_valid' then sum its negation.
            from pyspark.sql.functions import col, udf
            
            def validate_udf(date_str):
                if date_str is None:
                    return False
                try:
                    datetime.strptime(str(date_str), '%Y-%m-%d')
                    return True
                except ValueError:
                    return False

            # Apply UDF for validation (more performant than regex on large datasets sometimes, but regex is fine here)
            validate_date_udf = udf(validate_invalid_date_count(df)) 
            # Actually simpler to use built-in functions or a custom logic within SQL if possible.
            
            # Let's stick to Python-side UDF for clarity and robustness given the complex validation rules (regex + calendar check).
            def is_valid_date_str(date_val):
                try:
                    date_obj = datetime.strptime(str(date_val), '%Y-%m-%d')
                    return True
                except ValueError:
                    return False
            
            # Create a column indicating validity. If invalid, set to 1 (invalid count). Else 0.
            df_with_validity_flagged_invalid = df_global_events.withColumn(
                "is_date_valid", 
                udf(is_valid_date_str)
            )

            total_rows = df_with_validity_flagged_invalid.count()
            
            # Count invalid dates: where is_date_valid == false (or 0 if we inverted logic, but here True=valid)
            count_invalid_dates = df_with_validity_flagged_invalid.filter(col("is_date_valid") != True).count()

            return total_rows - count_invalid_dates
        
        # Re-implementing the date check more efficiently using SQL expressions where possible or simple UDFs.
        # Let's use a simpler approach: filter out nulls, then try to parse. 
        # If parsing fails -> invalid.
        
        df_clean = df_global_events.filter("event_date IS NOT NULL")
        
        def count_invalid_dates(df):
            from pyspark.sql.functions import udf
            
            def is_valid(date_str):
                if not isinstance(date_str, str) or len(date_str.strip()) != 10:
                    return False
                try:
                    datetime.strptime(str(date_str), '%Y-%m-%d')
                    return True
                except ValueError:
                    return False
            
            # Apply UDF. Note: In production, consider using Spark SQL functions if available (e.g., to_date) but manual check is safer for strict formats.
            df_validated = df.withColumn("is_valid", udf(is_valid))
            
            invalid_count = df_validated.filter(col("is_valid") == False).count()
            return invalid_count

        # 2. Check for unknown actor types ('actor_type') not in ['human', 'organization']
        def count_unknown_actor_types(df):
            from pyspark.sql.functions import udf
            
            valid_types = {'human', 'organization'}
            
            def is_valid_actor(actor_str):
                if actor_str is None:
                    return False # Treat null as unknown/invalid for this check? Or skip. 
                                # Requirement says "unknown", usually implies not in list. Nulls are often excluded unless specified otherwise.
                                # Let's assume non-null values must be one of the valid types. If null, it might be considered missing data rather than 'unknown type'.
                                # However, to be safe and strict: if not None AND not in set -> invalid.
                return actor_str.lower() in [t.strip().lower() for t in valid_types]

            df_validated = df.withColumn("is_actor_type_valid", udf(is_valid_actor))
            
            count_unknown = df.filter(col("actor_type").isin(['human', 'organization'])).count() # This counts VALID ones. 
            total_non_null_actors = df.filter(col("actor_type") != None).count()
            return total_non_null_actors - count_unknown

        # 3. Check for missing country codes ('country_code')
        def count_missing_countries(df):
            from pyspark.sql.functions import col
            
            # Count rows where country_code is NULL or empty string (if treated as missing)
            df_clean = df.filter(col("country_code") != None & col("country_code").isNotNull()) 
            total_rows = df.count()
            
            null_count = df.filter(col("country_code").isNull()).count()
            empty_string_count = df.filter((col("country_code") == "").or_(col("country_code").like("%"))) # Assuming non-null but empty is also missing
            
            return null_count + (df.filter(col("country_code").isNotNull() & col("country_code").isin([])).count()) if False else 0
            # Simpler: Just count NULLs and potentially empty strings.
            
        def get_missing_countries(df):
            from pyspark.sql.functions import udf
            
            def is_not_empty(country_str):
                return country_str != None and str(country_str).strip() != ""

            df_clean = df.withColumn("is_country_valid", udf(is_not_empty))
            missing_count = df.filter(col("country_code").isNull()).count() + \
                           df.filter((col("country_code") == "").or_(col("country_code").like("%")) and col("country_code").notNull()).count() # Simplified logic
            
            return missing_count

        # 4. Check for duplicate global_event_id values
        def count_duplicate_global_ids(df):
            from pyspark.sql.functions import udf, col
        
            df_dedup = df.groupBy(col("global_event_id")).agg(count("*").alias("count"))
            
            duplicates_df = df_dedup.filter(col("count") > 1) # Rows with more than one occurrence
            
            total_duplicates_count = sum(duplicates_df.select("count").rdd.map(lambda x: int(x[0]))).collect()[0] if len(duplicates_df.collect()) == 0 else None
            # Actually, the count of duplicate rows is (Total - Unique) or Sum(count-1 for each group with >1)
            
            total_rows = df.count()
            unique_ids_count = df_dedup.filter(col("count") == 1).sum().collect()[0] if len(df_dedup.collect()) else 0
            
            # Number of duplicate entries (rows that appear more than once, excluding the first instance)
            dup_entries = total_rows - unique_ids_count
        
        return {
            "total_records": df_global_events.count(),
            "invalid_dates": count_invalid_dates(df_global_events),
            "unknown_actor_types": count_unknown_actor_types(df_global_events),
            "missing_countries": get_missing_countries(df_global_events),
            "duplicate_event_ids": count_duplicate_global_ids(df_global_events)
        }

    except Exception as e:
        return {"error": str(e)}
