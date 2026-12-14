with source as (
    select * from {{ source('raw', 'reviews') }}
)

select
    cast(review_id as integer)      as review_id,
    cast(order_id as integer)       as order_id,
    cast(product__id as integer)    as product_id,
    cast(rating as integer)         as rating,
    nullif(trim(text), '')          as review_text,
    cast(created_at as timestamp)   as created_at
from source
where cast(rating as integer) between 1 and 5
  and nullif(trim(text), '') is not null
qualify row_number() over (
    partition by cast(review_id as integer)
    order by cast(created_at as timestamp) asc
) = 1