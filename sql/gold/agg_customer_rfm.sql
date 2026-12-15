CREATE OR REPLACE TABLE `analytics_gold.agg_customer_rfm` AS
WITH max_dataset_date AS (
    SELECT MAX(order_date) AS reference_date FROM `analytics_gold.fact_orders`
),
customer_aggregates AS (
    SELECT 
        c.customer_unique_id,
        MAX(f.order_date) AS last_order_date,
        COUNT(DISTINCT f.order_id) AS order_frequency,
        SUM(f.order_total_value) AS total_monetary_value
    FROM `analytics_gold.fact_orders` f
    JOIN `analytics_silver.dim_customers` c ON f.customer_id = c.customer_id
    GROUP BY c.customer_unique_id
),
rfm_scores AS (
    SELECT 
        ca.customer_unique_id,
        DATE_DIFF(m.reference_date, ca.last_order_date, DAY) AS recency_days,
        ca.order_frequency,
        ca.total_monetary_value,
        NTILE(4) OVER (ORDER BY DATE_DIFF(m.reference_date, ca.last_order_date, DAY) DESC) AS r_score,
        NTILE(4) OVER (ORDER BY ca.order_frequency ASC) AS f_score,
        NTILE(4) OVER (ORDER BY ca.total_monetary_value ASC) AS m_score
    FROM customer_aggregates ca
    CROSS JOIN max_dataset_date m
)
SELECT 
    customer_unique_id,
    recency_days,
    order_frequency,
    total_monetary_value,
    (r_score + f_score + m_score) AS composite_rfm_score,
    CASE 
        WHEN (r_score + f_score + m_score) >= 10 THEN 'Champions / High Value'
        WHEN (r_score + f_score + m_score) BETWEEN 7 AND 9 THEN 'Loyal Customers'
        WHEN (r_score + f_score + m_score) BETWEEN 4 AND 6 THEN 'At-Risk'
        ELSE 'Churned'
    END AS customer_segment
FROM rfm_scores;