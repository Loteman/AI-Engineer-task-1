-- מניעת הכפלת הכנסה: סך ההכנסה וההזמנות ששולמו ב-mart חייבים להיות זהים ל-fct_orders (paid בלבד).
-- 0 שורות = עבר.
with mart as (
    select sum(revenue) as revenue, sum(paid_orders) as paid_orders
    from {{ ref('mart_product_reviews') }}
),

fct as (
    select coalesce(sum(amount), 0) as revenue, count(*) as paid_orders
    from {{ ref('fct_orders') }}
    where status = 'paid'
)

select *
from mart, fct
where mart.revenue != fct.revenue
   or mart.paid_orders != fct.paid_orders
