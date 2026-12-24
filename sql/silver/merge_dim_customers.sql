-- =============================================================================
-- Milestone 2.2: Incremental MERGE for analytics_silver.dim_customers
-- =============================================================================
MERGE `project-a04fb5f5-51c7-472d-baf.analytics_silver.dim_customers` AS T
USING (
  SELECT
    customer_id,
    customer_unique_id,
    INITCAP(TRIM(customer_city)) AS customer_city,
    UPPER(TRIM(customer_state)) AS customer_state
  FROM `project-a04fb5f5-51c7-472d-baf.raw_ecommerce.stg_customers_daily`
) AS S
ON T.customer_id = S.customer_id
WHEN NOT MATCHED THEN
  INSERT (customer_id, customer_unique_id, customer_city, customer_state)
  VALUES (S.customer_id, S.customer_unique_id, S.customer_city, S.customer_state);