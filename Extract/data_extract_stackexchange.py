import xml.etree.ElementTree as ET
import json
import argparse
import sys
import os
from google.cloud import storage

# Name of your Service Account Key file
GOOGLE_KEY_FILE = 'gcp_credentials.json'

def parse_stackexchange_xml(file_path):
    """Parses local XML file and returns a list of dictionaries."""
    print(f"--- PARSING XML FILE: {file_path} ---")
    
    if not os.path.exists(file_path):
        print(f"Error: File {file_path} not found.")
        sys.exit(1)

    try:
        tree = ET.parse(file_path)
        root = tree.getroot()
        
        posts_list = []
        
        # Iterate over <row> tags
        for row in root.findall('row'):
            attr = row.attrib
            
            # Extract only relevant fields and standardize keys slightly
            post_data = {
                "id": attr.get("Id"),
                "post_type_id": attr.get("PostTypeId"),
                "score": int(attr.get("Score", 0)),
                "view_count": int(attr.get("ViewCount", 0)),
                "body": attr.get("Body"),
                "creation_date": attr.get("CreationDate"), # Keep string for Spark to fix
                "title": attr.get("Title"),
                "tags": attr.get("Tags"),
                "answer_count": int(attr.get("AnswerCount", 0)),
                "source": "stackexchange",
                "body": attr.get("Body"),
                "last_activity_date": attr.get("LastActivityDate"),
                "owner_user_id": attr.get("OwnerUserId"),
                "comment_count": int(attr.get("CommentCount", 0)),
                "last_editor_user_id": attr.get("LastEditorUserId"),
                "last_edit_date": attr.get("LastEditDate"),
            }
            posts_list.append(post_data)
            
        print(f"Parsed {len(posts_list)} rows from XML.")
        return posts_list

    except Exception as e:
        print(f"Error parsing XML: {e}")
        sys.exit(1)

def save_to_gcs(data, bucket_name, folder_name, filename):
    # (Reuse your existing GCS logic)
    if not os.path.exists(GOOGLE_KEY_FILE):
        print(f"ERROR: {GOOGLE_KEY_FILE} not found.")
        sys.exit(1)

    client = storage.Client.from_service_account_json(GOOGLE_KEY_FILE)
    
    try:
        bucket = client.get_bucket(bucket_name)
    except:
        bucket = client.create_bucket(bucket_name, location="US")

    blob_path = f"{folder_name}/{filename}"
    blob = bucket.blob(blob_path)
    blob.upload_from_string(json.dumps(data, indent=4))
    print(f"SUCCESS: XML Data uploaded to gs://{bucket_name}/{blob_path}")

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--xml_file", type=str, help="Local path to XML file", default="/Users/raghavkundra/projects/project-dm-2/raw_data/apple.stackexchange.com/Posts.xml")
    parser.add_argument("--bucket", type=str, default="project-dm-2")
    parser.add_argument("--folder", type=str, default="raw_data/stackexchange/apple")
    parser.add_argument("--filename", type=str, default="posts.json")
    
    args = parser.parse_args()
    
    data = parse_stackexchange_xml(args.xml_file)
    if len(data) > 0:
        save_to_gcs(data, args.bucket, args.folder, args.filename)