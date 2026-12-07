-- Customer review sentiment breakdown by product category
WITH order_products AS (
    SELECT DISTINCT order_id, product_sk
    FROM lakehouse.gold.fact_orders
)
SELECT
    p.product_category_name_english AS category,
    COUNT(*) AS total_reviews,
    ROUND(AVG(CAST(r.review_score AS DOUBLE)), 2) AS avg_score,
    SUM(r.is_positive) AS positive_reviews,
    SUM(r.is_negative) AS negative_reviews,
    SUM(r.is_neutral) AS neutral_reviews,
    ROUND(CAST(SUM(r.is_positive) AS DOUBLE) * 100.0 / NULLIF(COUNT(*), 0), 2) AS positive_rate_pct
FROM lakehouse.gold.fact_reviews r
JOIN order_products op ON r.order_id = op.order_id
JOIN lakehouse.gold.dim_product p ON op.product_sk = p.product_sk
WHERE p.product_sk <> -1
GROUP BY p.product_category_name_english
ORDER BY total_reviews DESC
