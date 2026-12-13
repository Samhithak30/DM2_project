from google.cloud import bigquery
from google.api_core.exceptions import NotFound
import sys
import os

# ==========================================
# CONFIGURATION
# ==========================================
# USAGE: python load_bq.py <gcs_parquet_uri> <dataset_name> <table_name>
# Example: python load_bq.py gs://my-bucket/processed/reddit/*.parquet apple_analysis_ds raw_reddit

if len(sys.argv) != 4:
    print("Usage: python load_bq.py <gcs_uri> <dataset_name> <table_name>")
    sys.exit(1)

gcs_uri = sys.argv[1]
dataset_name = sys.argv[2]
table_name = sys.argv[3]
KEY_FILE = 'gcp_credentials.json'

def load_data():
    # 1. Connect to BigQuery
    if not os.path.exists(KEY_FILE):
        print(f"Error: {KEY_FILE} not found. Make sure it is in the same folder.")
        sys.exit(1)
        
    client = bigquery.Client.from_service_account_json(KEY_FILE)

    # 2. Create Dataset (if not exists)
    dataset_id = f"{client.project}.{dataset_name}"
    try:
        client.get_dataset(dataset_id)
        print(f"DEBUG: Dataset {dataset_name} exists.")
    except NotFound:
        print(f"DEBUG: Dataset {dataset_name} not found. Creating it...")
        dataset = bigquery.Dataset(dataset_id)
        dataset.location = "US"
        client.create_dataset(dataset)

    # 3. Configure the Load Job
    table_id = f"{dataset_id}.{table_name}"
    
    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.PARQUET,
        
        # --- CRITICAL CHANGE HERE ---
        # WRITE_TRUNCATE: Erases the table and writes new data. 
        # Best for this project since we process the whole batch in Spark every time.
        # If you were processing "newly arrived data only", you would use WRITE_APPEND.
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        
        # Autodetect is safe because Parquet files have embedded schema
        autodetect=True 
    )

    print(f"DEBUG: Loading data from {gcs_uri} into {table_id}...")

    # 4. Run the Job
    try:
        load_job = client.load_table_from_uri(
            gcs_uri, 
            table_id, 
            job_config=job_config
        )
        
        # Wait for the job to complete
        load_job.result() 

        # Get the result
        destination_table = client.get_table(table_id)
        print(f"SUCCESS: Loaded {destination_table.num_rows} rows into {table_name}.")
        
    except Exception as e:
        print(f"CRITICAL ERROR loading BigQuery: {e}")
        sys.exit(1)

if __name__ == "__main__":
    load_data()