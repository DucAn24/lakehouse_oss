-- Olist revenue by customer region and state
SELECT
    c.customer_region AS region,
    c.customer_state AS state,
    COUNT(DISTINCT f.order_id) AS total_orders,
    ROUND(SUM(f.total_item_value), 2) AS total_revenue,
    ROUND(SUM(f.total_item_value) / NULLIF(COUNT(DISTINCT f.order_id), 0), 2) AS avg_order_value,
    ROUND(SUM(f.freight_value), 2) AS total_shipping_cost
FROM lakehouse.gold.fact_orders f
JOIN lakehouse.gold.dim_customer c ON f.customer_sk = c.customer_sk
JOIN lakehouse.gold.dim_date d ON f.date_sk = d.date_sk
WHERE c.customer_sk <> -1
GROUP BY c.customer_region, c.customer_state
ORDER BY total_revenue DESC
