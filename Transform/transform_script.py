from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_unixtime, to_timestamp, lit, concat, when, size, split, expr
from pyspark.sql.types import LongType
import sys

# ==========================================
# CONFIGURATION & ARGS
# ==========================================
# Usage: python transform_script.py <source_type> <input_gcs_path> <output_gcs_path>
# Example: python transform_script.py reddit gs://bucket/raw/reddit.json gs://bucket/processed/reddit/

if len(sys.argv) != 4:
    print("Error: Missing arguments. Usage: <source_type> <input_path> <output_path>")
    sys.exit(1)

source_type = sys.argv[1].lower()
input_path = sys.argv[2]
output_path = sys.argv[3]

def run_transformation():
    spark = SparkSession.builder \
        .appName(f"ETL_Unified_{source_type}") \
        .getOrCreate()

    print("\n" + "="*50)
    print(f"DEBUG: Starting Job")
    print(f"DEBUG: Source Type: {source_type}")
    print(f"DEBUG: Input Path:  {input_path}")
    print(f"DEBUG: Output Path: {output_path}")
    print("="*50 + "\n")

    # 1. READ DATA
    try:
        # multiline=true is essential for standard JSON arrays
        df = spark.read.option("multiline", "true").json(input_path)
        print(f"DEBUG: Successfully read file. Row count: {df.count()}")
    except Exception as e:
        print(f"CRITICAL ERROR: Could not read file at {input_path}")
        print(f"Error Details: {e}")
        sys.exit(1)

    processed_df = None

    # 2. TRANSFORM BASED ON SOURCE
    print("DEBUG: Applying transformation logic...")

    if source_type == "reddit":
        # --- REDDIT LOGIC ---
        # 1. Convert Unix Time (1698765432) -> Timestamp
        # 2. Map 'selftext' -> 'body'
        # 3. Map 'num_comments' -> 'engagement_count'
        
        processed_df = df.select(
            col("id").alias("post_id"),
            col("title"),
            col("selftext").alias("body"),
            col("score").cast(LongType()),
            col("num_comments").cast(LongType()).alias("engagement_count"),
            from_unixtime(col("created_utc")).cast("timestamp").alias("created_at"),
            col("url"),
            lit("reddit").alias("platform"),
            lit("apple").alias("topic"),
            
            # Metric: Reddit Viral Score (Comments are weighted 2x)
            expr("score + (num_comments * 2)").alias("viral_score"),
            
            # Metric: Word Count
            size(split(col("title"), " ")).alias("title_word_count")
        )

    elif source_type == "stackexchange":
        # --- STACKEXCHANGE LOGIC ---
        # 1. FILTER: Keep only Questions (PostTypeId="1"). Answers ("2") have no Title.
        # 2. Convert ISO Time ("2010-08-17T...") -> Timestamp
        # 3. Map 'AnswerCount' -> 'engagement_count' (Answers are the main engagement unit)
        # 4. Construct URL manually
        
        # Check if 'post_type_id' exists (it might be camelCase or mixed depending on extraction)
        # Using the exact key from your xml_extract.py: "post_type_id"
        
        df_questions = df.filter(col("post_type_id") == "1")
        print(f"DEBUG: Filtered {df.count()} raw rows down to {df_questions.count()} Questions.")

        processed_df = df_questions.select(
            col("id").alias("post_id"),
            col("title"),
            col("body"),
            col("score").cast(LongType()),
            col("answer_count").cast(LongType()).alias("engagement_count"),
            
            # Standardize Timestamp
            to_timestamp(col("creation_date")).alias("created_at"),
            
            # Construct URL: https://apple.stackexchange.com/questions/{id}
            concat(lit("https://apple.stackexchange.com/questions/"), col("id")).alias("url"),
            
            lit("stackexchange").alias("platform"),
            lit("apple").alias("topic"),
            
            # Metric: SE Viral Score (Answers are harder to get, weighted 5x)
            expr("score + (answer_count * 5)").alias("viral_score"),
            
            # Metric: Word Count
            size(split(col("title"), " ")).alias("title_word_count")
        )

    else:
        print(f"ERROR: Unknown source_type '{source_type}'. Use 'reddit' or 'stackexchange'.")
        sys.exit(1)

    # 3. VERIFY OUTPUT SCHEMA
    print("DEBUG: Final Schema:")
    processed_df.printSchema()
    
    print("DEBUG: Sample Data (Top 2):")
    processed_df.show(2, truncate=True, vertical=True)

    # 4. WRITE TO GCS (PARQUET)
    print(f"DEBUG: Writing parquet files to {output_path}...")
    processed_df.write.mode("overwrite").parquet(output_path)
    
    print("SUCCESS: Job completed.")
    spark.stop()

if __name__ == "__main__":
    run_transformation()