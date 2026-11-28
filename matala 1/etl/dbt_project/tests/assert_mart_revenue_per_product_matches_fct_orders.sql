-- מניעת הכפלת הכנסה לפי מוצר: revenue ו-paid_orders של כל מוצר זהים ל-fct_orders (paid בלבד).
-- 0 שורות = עבר.
with fct as (
    select product_id, count(*) as paid_orders, sum(amount) as revenue
    from {{ ref('fct_orders') }}
    where status = 'paid'
    group by product_id
)

select m.product_id, m.paid_orders, f.paid_orders as fct_paid_orders, m.revenue, f.revenue as fct_revenue
from {{ ref('mart_product_reviews') }} m
left join fct f using (product_id)
where m.paid_orders != coalesce(f.paid_orders, 0)
   or m.revenue != coalesce(f.revenue, 0)
