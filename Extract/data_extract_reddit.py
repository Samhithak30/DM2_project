import praw
import json
import argparse
import sys
import os
from datetime import datetime, timedelta
from google.cloud import storage

# ==========================================
# CONFIGURATION SECTION
# ==========================================
REDDIT_CLIENT_ID = os.environ.get("REDDIT_CLIENT_ID")
REDDIT_CLIENT_SECRET = os.environ.get("REDDIT_CLIENT_SECRET")
REDDIT_USER_AGENT = os.environ.get("REDDIT_USER_AGENT", 'script:university_etl_project:v1 (by /u/student)')

# Name of your Service Account Key file (Must be in same folder)
GOOGLE_KEY_FILE = 'gcp_credentials.json'

def get_reddit_conn():
    """Connects to Reddit"""
    try:
        reddit = praw.Reddit(
            client_id=REDDIT_CLIENT_ID,
            client_secret=REDDIT_CLIENT_SECRET,
            user_agent=REDDIT_USER_AGENT
        )
        return reddit
    except Exception as e:
        print(f"Error connecting to Reddit: {e}")
        sys.exit(1)

def fetch_posts(subreddit_name, limit, min_hours, max_hours):
    """(Same logic as before - Fetches and filters posts)"""
    reddit = get_reddit_conn()
    subreddit = reddit.subreddit(subreddit_name)
    
    now = datetime.utcnow()
    start_time = now - timedelta(hours=min_hours)
    end_time = now - timedelta(hours=max_hours)

    print(f"--- FETCHING DATA ---")
    print(f"Subreddit: r/{subreddit_name}")
    print(f"Window: {min_hours}h ago to {max_hours}h ago")
    
    posts_list = []
    
    # Using 'new' is best for time-based ETL
    for post in subreddit.new(limit=limit):
        post_date = datetime.fromtimestamp(post.created_utc)
        
        if start_time <= post_date <= end_time:
            post_data = {
                "id": post.id,
                "title": post.title,
                "author": str(post.author),
                "author_flair_text": post.author_flair_text,
                "clicked": post.clicked,
                "comments": post.num_comments,
                "distinguished": post.distinguished,
                "edited": post.edited,
                "is_original_content": post.is_original_content,
                "link_flair_template_id": post.author_flair_template_id,
                "link_flair_text": post.link_flair_text,
                "locked": post.locked,
                "name": post.name,
                "permalink": post.permalink,
                "saved": post.saved,
                "score": post.score,
                "num_comments": post.num_comments,
                "created_utc": post.created_utc,
                "created_str": post_date.strftime('%Y-%m-%d %H:%M:%S'),
                "selftext": post.selftext[:500],
                "url": post.url,
                "upvote_ratio": post.upvote_ratio,
                "is_self_post": post.is_self,
                "is_video": post.is_video,
                "over_18": post.over_18,
                "spoiler": post.spoiler,
                "stickied": post.stickied,
            }
            posts_list.append(post_data)

    print(f"Extracted {len(posts_list)} posts.")
    return posts_list

def save_to_gcs(data, bucket_name, folder_name, filename):
    """
    Uploads the JSON data directly to Google Cloud Storage.
    """
    # 1. Connect to GCP
    if not os.path.exists(GOOGLE_KEY_FILE):
        print(f"ERROR: Could not find {GOOGLE_KEY_FILE}. Is it in this folder?")
        sys.exit(1)

    client = storage.Client.from_service_account_json(GOOGLE_KEY_FILE)

    # 2. Get or Create the Bucket
    try:
        bucket = client.get_bucket(bucket_name)
        print(f"Found existing bucket: {bucket_name}")
    except:
        print(f"Bucket not found. Creating {bucket_name}...")
        bucket = client.create_bucket(bucket_name, location="US")

    # 3. Define the path (Folder structure is crucial for Data Lakes)
    # e.g., raw/technology/2023-10-27/data.json
    blob_path = f"{folder_name}/{filename}"
    blob = bucket.blob(blob_path)

    # 4. Upload
    blob.upload_from_string(json.dumps(data, indent=4))
    
    print(f"SUCCESS: Data uploaded to gs://{bucket_name}/{blob_path}")

# ==========================================
# MAIN EXECUTION
# ==========================================
if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Reddit ETL - GCP Uploader")
    
    # Extraction Params
    parser.add_argument("--subreddit", type=str, default="apple")
    parser.add_argument("--limit", type=int, default=50000)
    parser.add_argument("--min_hours", type=int, default=100000)
    parser.add_argument("--max_hours", type=int, default=0)
    
    # GCP Params
    # CHANGE DEFAULT BUCKET NAME HERE to something unique (e.g., reddit-etl-yourname)
    parser.add_argument("--bucket", type=str, default="project-dm-2", help="GCS Bucket Name")
    parser.add_argument("--folder", type=str, default="raw_data/reddit/apple", help="Folder inside bucket")
    parser.add_argument("--filename", type=str, default="posts.json", help="Filename")

    args = parser.parse_args()

    # 1. Fetch
    data = fetch_posts(args.subreddit, args.limit, args.min_hours, args.max_hours)

    # 2. Upload (Only if we found data)
    if len(data) > 0:
        print(f"Uploading {len(data)} records to GCS...")
        print(data[0])  # Print first record for verification
        save_to_gcs(data, args.bucket, args.folder, args.filename)
    else:
        print("No data found to upload.")