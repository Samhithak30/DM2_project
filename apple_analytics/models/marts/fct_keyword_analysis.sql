{{ config(materialized='table') }}

with posts as (
    select * from {{ ref('dim_unified_posts') }}
)

select 
    platform,
    date_trunc(post_date, month) as month_start,
    
    -- Keyword Flagging (Simple SQL NLP)
    count(case when lower(title) like '%iphone%' or lower(body) like '%iphone%' then 1 end) as mentions_iphone,
    count(case when lower(title) like '%mac%' or lower(body) like '%mac%' or lower(title) like '%macbook%' then 1 end) as mentions_mac,
    count(case when lower(title) like '%ipad%' or lower(body) like '%ipad%' then 1 end) as mentions_ipad,
    count(case when lower(title) like '%watch%' or lower(body) like '%watch%' then 1 end) as mentions_watch,
    count(case when lower(title) like '%vision%' or lower(body) like '%vision pro%' then 1 end) as mentions_vision_pro,
    
    count(post_id) as total_posts
from posts
group by 1, 2