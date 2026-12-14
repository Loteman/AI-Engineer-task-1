with products as (
    select
        product_id,
        product_name,
        category
    from {{ ref('stg_products') }}
),

reviews_agg as (
    select
        product_id,
        count(*)                                            as review_count,
        round(avg(rating), 2)                               as avg_rating,
        sum(case when rating <= 2 then 1 else 0 end)        as negative_reviews
    from {{ ref('stg_reviews') }}
    group by product_id
),

sales_agg as (
    select
        product_id,
        count(*)                as paid_orders,
        round(sum(amount), 2)   as revenue
    from {{ ref('fct_orders') }}
    where status = 'paid'
    group by product_id
)

select
    p.product_id,
    p.product_name,
    p.category,
    coalesce(r.review_count, 0)     as review_count,
    r.avg_rating                    as avg_rating,
    coalesce(r.negative_reviews, 0) as negative_reviews,
    coalesce(s.paid_orders, 0)      as paid_orders,
    coalesce(s.revenue, 0)          as revenue
from products p
left join reviews_agg r on r.product_id = p.product_id
left join sales_agg s   on s.product_id = p.product_id
order by p.product_id