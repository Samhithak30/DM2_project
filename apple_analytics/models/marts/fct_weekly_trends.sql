{{ config(materialized='table') }}

with posts as (
    select * from {{ ref('dim_unified_posts') }}
)

select
    DATE_TRUNC(post_date, WEEK) as week_start,
    platform,
    
    -- Activity Metrics
    count(post_id) as total_posts,
    
    -- Engagement Metrics
    sum(score) as total_score,
    avg(score) as avg_score,
    sum(engagement_count) as total_comments_answers,
    avg(viral_score) as avg_viral_impact,
    
    -- Content Metrics
    avg(title_word_count) as avg_title_length

from posts
group by 1, 2
order by 1 desc, 2