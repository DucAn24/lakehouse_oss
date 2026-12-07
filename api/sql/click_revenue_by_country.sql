-- Clickstream revenue by country and discount behavior
SELECT
    c.country,
    COUNT(DISTINCT o.order_id) AS total_orders,
    ROUND(SUM(o.total_usd), 2) AS total_revenue_usd,
    ROUND(AVG(o.total_usd), 2) AS avg_order_value_usd,
    ROUND(AVG(o.discount_pct), 2) AS avg_discount_pct
FROM lakehouse.gold.fact_click_orders o
JOIN lakehouse.gold.dim_click_customer c ON o.customer_sk = c.customer_sk
WHERE c.customer_sk <> -1
GROUP BY c.country
ORDER BY total_revenue_usd DESC
