-- =============================================================================
-- Milestone 2.4: Refresh analytics_gold.agg_customer_rfm using CURRENT_DATE()
-- =============================================================================
CREATE OR REPLACE TABLE `project-a04fb5f5-51c7-472d-baf.analytics_gold.agg_customer_rfm` AS
WITH customer_metrics AS (
  SELECT
    c.customer_unique_id,
    DATE_DIFF(CURRENT_DATE(), MAX(f.order_date), DAY) AS recency_days,
    COUNT(DISTINCT f.order_id) AS order_frequency,
    ROUND(SUM(f.order_total_value), 2) AS total_monetary_value
  FROM `project-a04fb5f5-51c7-472d-baf.analytics_gold.fact_orders` f
  JOIN `project-a04fb5f5-51c7-472d-baf.analytics_silver.dim_customers` c
    ON f.customer_id = c.customer_id
  GROUP BY c.customer_unique_id
),
rfm_scores AS (
  SELECT
    customer_unique_id,
    recency_days,
    order_frequency,
    total_monetary_value,
    NTILE(5) OVER (ORDER BY recency_days DESC) AS r_score,
    NTILE(5) OVER (ORDER BY order_frequency ASC) AS f_score,
    NTILE(5) OVER (ORDER BY total_monetary_value ASC) AS m_score
  FROM customer_metrics
)
SELECT
  customer_unique_id,
  recency_days,
  order_frequency,
  total_monetary_value,
  (r_score + f_score + m_score) AS composite_rfm_score,
  CASE
    WHEN (r_score + f_score + m_score) >= 13 THEN 'Champions / High Value'
    WHEN (r_score + f_score + m_score) >= 10 THEN 'Loyal Customers'
    WHEN (r_score + f_score + m_score) >= 7 THEN 'At-Risk'
    ELSE 'Churned'
  END AS customer_segment
FROM rfm_scores;