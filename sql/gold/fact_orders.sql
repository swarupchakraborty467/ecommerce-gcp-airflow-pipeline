CREATE OR REPLACE TABLE `analytics_gold.fact_orders` AS
WITH aggregated_items AS (
    SELECT 
        order_id,
        COUNT(order_item_id) AS total_items,
        SUM(price) AS gross_item_value,
        SUM(freight_value) AS total_shipping_cost
    FROM `raw_ecommerce.stg_items`
    GROUP BY order_id
),
aggregated_payments AS (
    SELECT 
        order_id,
        STRING_AGG(DISTINCT payment_type, ', ') AS payment_methods,
        SUM(payment_value) AS total_paid_amount
    FROM `raw_ecommerce.stg_payments`
    GROUP BY order_id
)
SELECT 
    o.order_id,
    o.customer_id,
    o.order_status,
    TIMESTAMP(o.order_purchase_timestamp) AS order_purchase_time,
    DATE(o.order_purchase_timestamp) AS order_date,
    DATE_DIFF(DATE(o.order_delivered_customer_date), DATE(o.order_purchase_timestamp), DAY) AS actual_delivery_days,
    DATE_DIFF(DATE(o.order_estimated_delivery_date), DATE(o.order_delivered_customer_date), DAY) AS delivery_sla_delta_days,
    COALESCE(i.gross_item_value, 0) AS gross_item_value,
    COALESCE(i.total_shipping_cost, 0) AS total_shipping_cost,
    COALESCE(p.total_paid_amount, 0) AS order_total_value,
    COALESCE(i.total_items, 0) AS total_items,
    COALESCE(p.payment_methods, 'Unknown') AS payment_methods
FROM `raw_ecommerce.stg_orders` o
LEFT JOIN aggregated_items i ON o.order_id = i.order_id
LEFT JOIN aggregated_payments p ON o.order_id = p.order_id
WHERE o.order_status = 'delivered';