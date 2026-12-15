CREATE OR REPLACE TABLE `analytics_silver.dim_sellers` AS
SELECT DISTINCT
    seller_id,
    UPPER(TRIM(seller_city)) AS seller_city,
    UPPER(TRIM(seller_state)) AS seller_state
FROM 
    `raw_ecommerce.stg_sellers`
WHERE 
    seller_id IS NOT NULL;