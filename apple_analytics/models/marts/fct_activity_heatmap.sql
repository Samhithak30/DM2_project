{{ config(materialized='table') }}

with posts as (
    select * from {{ ref('dim_unified_posts') }}
)

select 
    platform,
    -- Extract Day of Week (1=Sunday, 2=Monday...)
    EXTRACT(DAYOFWEEK from created_at) as day_of_week,
    -- Extract Hour of Day (0-23)
    EXTRACT(HOUR from created_at) as hour_of_day,
    
    count(post_id) as total_posts,
    avg(engagement_count) as avg_engagement
    
from posts
group by 1, 2, 3
order by 1, 2, 3