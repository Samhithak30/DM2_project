import os
import praw
import sys

# Configuration
REDDIT_CLIENT_ID = os.environ.get("REDDIT_CLIENT_ID")
REDDIT_CLIENT_SECRET = os.environ.get("REDDIT_CLIENT_SECRET")
REDDIT_USER_AGENT = os.environ.get("REDDIT_USER_AGENT", 'script:university_etl_project:v1 (by /u/student)')

def verify_limit():
    print("Connecting to Reddit...")
    reddit = praw.Reddit(
        client_id=REDDIT_CLIENT_ID,
        client_secret=REDDIT_CLIENT_SECRET,
        user_agent=REDDIT_USER_AGENT
    )
    
    subreddit_name = "apple"
    # Try to fetch more than the typical 1000 limit to verify behavior
    limit_to_try = 2000
    
    print(f"Attempting to fetch {limit_to_try} posts from r/{subreddit_name}...")
    
    subreddit = reddit.subreddit(subreddit_name)
    count = 0
    
    # Using 'new' listing
    try:
        for post in subreddit.new(limit=limit_to_try):
            count += 1
            if count % 100 == 0:
                print(f"Fetched {count} posts...")
    except Exception as e:
        print(f"Error during fetching: {e}")
            
    print(f"Finished. Total posts fetched: {count}")
    
    if count < limit_to_try:
        print(f"Note: Requested {limit_to_try}, but only got {count}.")
        print("This confirms the Reddit API limit (usually around 1000 items for listing endpoints).")
        print("To fetch more historical data, you typically need to use a different approach (like Pushshift, though it has restrictions now, or collecting over time).")
    else:
        print("Success! Fetched all requested posts.")

if __name__ == "__main__":
    verify_limit()
