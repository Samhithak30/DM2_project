import subprocess
import sys
import time
import os

BUCKET_NAME = "project-dm-2-final"
BQ_DATASET = "apple_analysis_ds"

XML_FILE_LOCAL_PATH = "/Users/samhithaks/Documents/project-dm-2/raw_data/apple.stackexchange.com/Posts.xml"


DBT_PROJECT_DIR = "./apple_analytics"


GCS_RAW_REDDIT = f"raw_data/reddit/apple/posts.json"
GCS_RAW_SE = f"raw_data/stackexchange/apple/posts.json"
GCS_PROC_REDDIT = f"gs://{BUCKET_NAME}/processed/reddit/apple/"
GCS_PROC_SE = f"gs://{BUCKET_NAME}/processed/stackexchange/apple/"


def run_step(step_name, command):
    print("\n" + "="*60)
    print(f" STARTING STEP: {step_name}")
    print(f"   Command: {command}")
    print("="*60)
    
    start_time = time.time()
    
    try:
        result = subprocess.run(command, shell=True, check=True, text=True)
        duration = time.time() - start_time
        print(f"SUCCESS: {step_name} completed in {duration:.2f} seconds.")
        
    except subprocess.CalledProcessError as e:
        print(f"\nERROR: Pipeline failed at step '{step_name}'.")
        sys.exit(1)

# ==========================================
# MAIN PIPELINE
# ==========================================
def main():
    total_start = time.time()
    print("Combined ETL Pipeline for Reddit & StackExchange")
    print("----------------------------------------------")

    # ---------------------------
    # PHASE 1: EXTRACTION (Run Automatically)
    # ---------------------------
    
    # 1. Extract Reddit
    run_step(
        "Extract Reddit (r/apple)",
        f"python /Users/samhithaks/Documents/project-dm-2/Extract/data_extract_reddit.py --subreddit apple --bucket {BUCKET_NAME} --folder raw_data/reddit/apple --filename posts.json"
    )

    # 2. Extract StackExchange
    run_step(
        "Extract StackExchange (XML Parse)",
        f"python /Users/samhithaks/Documents/project-dm-2/Extract/data_extract_stackexchange.py --xml_file \"{XML_FILE_LOCAL_PATH}\" --bucket {BUCKET_NAME} --folder raw_data/stackexchange/apple --filename posts.json"
    )

    # ---------------------------
    # PHASE 2: MANUAL TRANSFORMATION (DATAPROC)
    # ---------------------------
    
    print("\n" + "!"*60)
    # print("⏸  PAUSING PIPELINE FOR MANUAL DATAPROC EXECUTION")
    # print("!"*60)
    # print("Please go to GCP Console -> Dataproc -> Jobs -> Submit Job")
    # print("Submit TWO PySpark jobs using your 'transform_script.py' with the following arguments:")
    print("\n--- JOB 1 (REDDIT) ---")
    print(f"Arguments: reddit gs://{BUCKET_NAME}/{GCS_RAW_REDDIT} {GCS_PROC_REDDIT}")
    print("\n--- JOB 2 (STACKEXCHANGE) ---")
    print(f"Arguments: stackexchange gs://{BUCKET_NAME}/{GCS_RAW_SE} {GCS_PROC_SE}")
    print("-" * 60)
    
    # THIS IS THE PAUSE COMMAND
    input("EXECUTING PySpark jobs on Dataproc...")

    # ---------------------------
    # PHASE 3: LOAD (BIGQUERY)
    # ---------------------------

    # 5. Load Reddit Parquet to BigQuery
    run_step(
        "Load BigQuery (Reddit)",
        f"python /Users/samhithaks/Documents/project-dm-2/Load/load_bq.py {GCS_PROC_REDDIT}*.parquet {BQ_DATASET} raw_reddit"
    )

    # 6. Load StackExchange Parquet to BigQuery
    run_step(
        "Load BigQuery (StackExchange)",
        f"python /Users/samhithaks/Documents/project-dm-2/Load/load_bq.py {GCS_PROC_SE}*.parquet {BQ_DATASET} raw_stackexchange"
    )

    # ---------------------------
    # PHASE 4: ANALYTICS (DBT)
    # ---------------------------
    
    print("\nData loaded to BigQuery. Ready for dbt transformation.")
    input("Running dbt models...")

    # 7. Run DBT Models
    run_step(
        "DBT Transformation (Data Warehouse)",
        f"dbt run --project-dir {DBT_PROJECT_DIR}"
    )

    # ---------------------------
    # SUMMARY
    # ---------------------------
    total_duration = time.time() - total_start
    print("\n" + "#"*60)
    print(f" PIPELINE COMPLETED SUCCESSFULLY IN {total_duration:.2f} SECONDS")
    print("#"*60)

if __name__ == "__main__":
    main()