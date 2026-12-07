SELECT COUNT(DISTINCT product_id) AS product_count
FROM lakehouse.gold.dim_product
WHERE product_sk <> -1
