-- ה-mart מכיל שורה אחת בדיוק לכל מוצר ב-stg_products (גם מוצר בלי ביקורות). 0 שורות = עבר.
select p.product_id, count(m.product_id) as mart_rows
from {{ ref('stg_products') }} p
left join {{ ref('mart_product_reviews') }} m using (product_id)
group by p.product_id
having count(m.product_id) != 1
