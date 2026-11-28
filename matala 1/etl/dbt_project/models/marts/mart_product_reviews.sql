-- תרגיל כיתה - שלב 3: טבלת mart לכל מוצר
-- ================================================
-- שורה אחת לכל מוצר (כל 8 המוצרים, גם בלי ביקורות!) עם העמודות:
--   product_id, product_name, category,
--   review_count, avg_rating (מעוגל ל-2 ספרות), negative_reviews (דירוג <= 2),
--   paid_orders, revenue (רק הזמנות בסטטוס paid, מתוך fct_orders)
--
-- ביקורות והזמנות מסוכמות בנפרד לפי מוצר לפני החיבור. חיבור ישיר של הזמנות לביקורות
-- היה משכפל כל הזמנה לפי מספר הביקורות של המוצר ומנפח את ההכנסה.
-- amount כבר כולל את הכמות, ולכן לא מכפילים ב-quantity.

with reviews as (
    select
        product_id,
        count(*)                              as review_count,
        round(avg(rating), 2)                 as avg_rating,
        count(*) filter (where rating <= 2)   as negative_reviews
    from {{ ref('stg_reviews') }}
    group by product_id
),

sales as (
    select
        product_id,
        count(*)      as paid_orders,
        sum(amount)   as revenue
    from {{ ref('fct_orders') }}
    where status = 'paid'
    group by product_id
)

select
    p.product_id,
    p.product_name,
    p.category,
    coalesce(r.review_count, 0)       as review_count,
    r.avg_rating,
    coalesce(r.negative_reviews, 0)   as negative_reviews,
    coalesce(s.paid_orders, 0)        as paid_orders,
    coalesce(s.revenue, 0)            as revenue
from {{ ref('stg_products') }} p
left join reviews r using (product_id)
left join sales s using (product_id)
order by p.product_id
