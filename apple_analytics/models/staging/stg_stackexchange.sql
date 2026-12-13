with source as (
    select * from {{ source('raw_data', 'raw_stackexchange') }}
)

select
    post_id,
    title,
    body,
    score,
    engagement_count,
    created_at,
    url,
    platform,
    viral_score,
    title_word_count,
    topic
from source