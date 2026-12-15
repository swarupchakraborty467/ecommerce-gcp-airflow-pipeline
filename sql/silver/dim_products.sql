CREATE OR REPLACE TABLE `analytics_silver.dim_products` AS
SELECT DISTINCT
    product_id,
    COALESCE(product_category_name, 'unknown') AS product_category,
    CAST(product_weight_g AS FLOAT64) AS weight_grams
FROM 
    `raw_ecommerce.stg_products`
WHERE 
    product_id IS NOT NULL;