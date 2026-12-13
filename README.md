# DM2 Project — Apple Community Analytics Pipeline

An end-to-end ELT pipeline on **Google Cloud Platform** that collects Apple-related discussions from **Reddit (r/apple)** and **Apple StackExchange**, standardizes them into one schema with **PySpark on Dataproc**, loads them into **BigQuery**, and models them with **dbt** into analytics-ready tables (weekly trends, activity heatmaps, product keyword mentions).

## Architecture

```
 Reddit API (PRAW)          StackExchange data dump (Posts.xml)
        │                                 │
        ▼                                 ▼
 Extract/data_extract_reddit.py   Extract/data_extract_stackexchange.py
        │                                 │
        └──────────► Google Cloud Storage ◄┘    raw JSON
                     raw_data/<source>/apple/posts.json
                              │
                              ▼
              Transform/transform_script.py   (PySpark on Dataproc)
                              │
                              ▼
                     Google Cloud Storage       Parquet
                     processed/<source>/apple/
                              │
                              ▼
                     Load/load_bq.py
                              │
                              ▼
          BigQuery  apple_analysis_ds.raw_reddit / raw_stackexchange
                              │
                              ▼
                  apple_analytics/  (dbt models)
           staging ──► dim_unified_posts ──► fact tables
```

`test.py` runs all of these steps in order as a single pipeline.

## Repository structure

| Path | Description |
|------|-------------|
| `Extract/data_extract_reddit.py` | Pulls posts from a subreddit via PRAW, filters them by time window, uploads JSON to GCS |
| `Extract/data_extract_stackexchange.py` | Parses the StackExchange `Posts.xml` dump and uploads JSON to GCS |
| `Extract/verify_reddit_limit.py` | Quick check of how many posts the Reddit API returns |
| `Transform/transform_script.py` | PySpark job that maps both sources to one schema and writes Parquet |
| `Load/load_bq.py` | Loads Parquet from GCS into BigQuery (creates the dataset if needed, overwrites the table) |
| `apple_analytics/` | dbt project with the staging and mart models |
| `test.py` | Orchestrator that runs extract → (Dataproc transform) → load → dbt |
| `requirements.txt` | Python dependencies |

## Unified schema

The transform step maps both sources to the same columns:

| Column | Reddit | StackExchange |
|--------|--------|---------------|
| `post_id` | `id` | `id` |
| `title` | `title` | `title` |
| `body` | `selftext` (first 500 chars) | `body` |
| `score` | `score` | `score` |
| `engagement_count` | `num_comments` | `answer_count` |
| `created_at` | `created_utc` (Unix → timestamp) | `creation_date` (ISO → timestamp) |
| `url` | `url` | built as `https://apple.stackexchange.com/questions/{id}` |
| `platform` | `reddit` | `stackexchange` |
| `topic` | `apple` | `apple` |
| `viral_score` | `score + 2 × comments` | `score + 5 × answers` |
| `title_word_count` | word count of title | word count of title |

The StackExchange data keeps **questions only** (`PostTypeId = 1`).

## dbt models

| Model | Type | Description |
|-------|------|-------------|
| `staging/stg_reddit` | view | Cleaned selection from `raw_reddit` |
| `staging/stg_stackexchange` | view | Cleaned selection from `raw_stackexchange` |
| `marts/dim_unified_posts` | table | Both sources combined (`UNION ALL`), plus `post_date` and `title_length_category` |
| `marts/fct_weekly_trends` | table | Posts, score, engagement and viral score per week and platform |
| `marts/fct_activity_heatmap` | table | Post counts and average engagement by day of week × hour of day |
| `marts/fct_keyword_analysis` | table | Monthly mentions of iPhone, Mac, iPad, Watch and Vision Pro |

Sources are defined in `apple_analytics/models/sources.yml`. They point to the GCP project `project-dm-2`, dataset `apple_analysis_ds`.

## Setup

### Prerequisites
- Python 3.10+
- A GCP project with Cloud Storage, BigQuery and Dataproc enabled
- A GCP service-account key with access to those services
- A Reddit API app (create one at https://www.reddit.com/prefs/apps)
- The Apple StackExchange data dump (`apple.stackexchange.com.7z` from the [Stack Exchange Data Dump](https://archive.org/details/stackexchange)). Extract `Posts.xml` into `raw_data/apple.stackexchange.com/`.

### Install
```bash
python -m venv ve
source ve/bin/activate
pip install -r requirements.txt
```
PySpark isn't in `requirements.txt` because the transform runs on Dataproc. To run it locally, also run `pip install pyspark`.

### Credentials
These files are gitignored. Never commit them.

1. Save your GCP service-account key as `gcp_credentials.json` in the directory you run the scripts from. For `test.py`, that's the repo root.
2. Set your Reddit credentials as environment variables (see `.env.example`):
   ```bash
   export REDDIT_CLIENT_ID=your_client_id
   export REDDIT_CLIENT_SECRET=your_client_secret
   export REDDIT_USER_AGENT="dm2-project by u/your_username"
   ```
3. Set up a dbt profile named `apple_analytics` in `~/.dbt/profiles.yml` that uses the BigQuery adapter. Point it at your project and at the `apple_analysis_ds` dataset.

## Running the pipeline

### All steps (orchestrated)
```bash
python test.py
```
The script extracts both sources to GCS, then pauses. While it waits, submit the two PySpark jobs on Dataproc (it prints the arguments). Press Enter to continue: it loads the data into BigQuery and runs `dbt run`.

Before you run it, change the settings at the top of `test.py` (`BUCKET_NAME`, `BQ_DATASET`, `XML_FILE_LOCAL_PATH`) and the absolute script paths to match your environment.

### Step by step
```bash
# 1. Extract
python Extract/data_extract_reddit.py --subreddit apple --bucket <bucket> \
    --folder raw_data/reddit/apple --filename posts.json
python Extract/data_extract_stackexchange.py --xml_file raw_data/apple.stackexchange.com/Posts.xml \
    --bucket <bucket> --folder raw_data/stackexchange/apple --filename posts.json

# 2. Transform (submit as a PySpark job on Dataproc, or run locally with pyspark)
#    args: <reddit|stackexchange> <input_gcs_json> <output_gcs_dir>
python Transform/transform_script.py reddit \
    gs://<bucket>/raw_data/reddit/apple/posts.json gs://<bucket>/processed/reddit/apple/
python Transform/transform_script.py stackexchange \
    gs://<bucket>/raw_data/stackexchange/apple/posts.json gs://<bucket>/processed/stackexchange/apple/

# 3. Load into BigQuery
python Load/load_bq.py "gs://<bucket>/processed/reddit/apple/*.parquet" apple_analysis_ds raw_reddit
python Load/load_bq.py "gs://<bucket>/processed/stackexchange/apple/*.parquet" apple_analysis_ds raw_stackexchange

# 4. Build dbt models
cd apple_analytics && dbt run
```

## Tech stack
Python · PRAW · Google Cloud Storage · Apache Spark (PySpark) on Dataproc · BigQuery · dbt
