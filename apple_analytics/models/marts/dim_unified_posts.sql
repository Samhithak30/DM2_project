{{ config(materialized='table') }}

with reddit as (
    select * from {{ ref('stg_reddit') }}
),

stackexchange as (
    select * from {{ ref('stg_stackexchange') }}
),

unified as (
    select * from reddit
    union all
    select * from stackexchange
)

select 
    *,
    -- Create a simplified date field for visualization grouping
    DATE(created_at) as post_date,
    -- Create a content category based on length
    CASE 
        WHEN title_word_count < 5 THEN 'Short Title'
        WHEN title_word_count > 15 THEN 'Long Title'
        ELSE 'Medium Title' 
    END as title_length_category
from unified