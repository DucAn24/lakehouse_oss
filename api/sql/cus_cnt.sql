SELECT COUNT(*) AS customer_count
FROM lakehouse.gold.dim_customer
WHERE customer_sk <> -1
