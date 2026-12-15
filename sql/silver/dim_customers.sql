CREATE OR REPLACE TABLE `analytics_silver.dim_customers` AS
SELECT DISTINCT
    customer_id,
    customer_unique_id,
    UPPER(TRIM(customer_city)) AS customer_city,
    UPPER(TRIM(customer_state)) AS customer_state
FROM 
    `raw_ecommerce.stg_customers`
WHERE 
    customer_id IS NOT NULL;