-- =============================================================================
-- Milestone 2.3: Incremental MERGE for analytics_gold.fact_orders
-- Grain: One row per delivered order_id
-- =============================================================================
MERGE `project-a04fb5f5-51c7-472d-baf.analytics_gold.fact_orders` AS T
USING (
  WITH daily_delivered AS (
    SELECT
      order_id,
      customer_id,
      order_status,
      order_purchase_timestamp AS order_purchase_time,
      DATE(order_purchase_timestamp) AS order_date,
      DATE_DIFF(DATE(order_delivered_customer_date), DATE(order_purchase_timestamp), DAY) AS actual_delivery_days,
      DATE_DIFF(DATE(order_estimated_delivery_date), DATE(order_delivered_customer_date), DAY) AS delivery_sla_delta_days
    FROM `project-a04fb5f5-51c7-472d-baf.raw_ecommerce.stg_orders_daily`
    WHERE order_status = 'delivered'
      AND order_delivered_customer_date IS NOT NULL
  ),
  item_aggs AS (
    SELECT
      order_id,
      ROUND(SUM(price), 2) AS gross_item_value,
      ROUND(SUM(freight_value), 2) AS total_shipping_cost,
      ROUND(SUM(price + freight_value), 2) AS order_total_value,
      COUNT(order_item_id) AS total_items
    FROM `project-a04fb5f5-51c7-472d-baf.raw_ecommerce.stg_items`
    WHERE order_id IN (SELECT order_id FROM daily_delivered)
    GROUP BY order_id
  ),
  payment_aggs AS (
    SELECT
      order_id,
      STRING_AGG(DISTINCT payment_type, ', ' ORDER BY payment_type) AS payment_methods
    FROM `project-a04fb5f5-51c7-472d-baf.raw_ecommerce.stg_payments`
    WHERE order_id IN (SELECT order_id FROM daily_delivered)
    GROUP BY order_id
  )
  SELECT
    d.order_id,
    d.customer_id,
    d.order_status,
    d.order_purchase_time,
    d.order_date,
    d.actual_delivery_days,
    d.delivery_sla_delta_days,
    COALESCE(i.gross_item_value, 0.0) AS gross_item_value,
    COALESCE(i.total_shipping_cost, 0.0) AS total_shipping_cost,
    COALESCE(i.order_total_value, 0.0) AS order_total_value,
    COALESCE(i.total_items, 0) AS total_items,
    COALESCE(p.payment_methods, 'unknown') AS payment_methods
  FROM daily_delivered d
  LEFT JOIN item_aggs i ON d.order_id = i.order_id
  LEFT JOIN payment_aggs p ON d.order_id = p.order_id
) AS S
ON T.order_id = S.order_id
WHEN MATCHED THEN
  UPDATE SET
    order_status = S.order_status,
    actual_delivery_days = S.actual_delivery_days,
    delivery_sla_delta_days = S.delivery_sla_delta_days,
    gross_item_value = S.gross_item_value,
    total_shipping_cost = S.total_shipping_cost,
    order_total_value = S.order_total_value,
    total_items = S.total_items,
    payment_methods = S.payment_methods
WHEN NOT MATCHED THEN
  INSERT (
    order_id, customer_id, order_status, order_purchase_time, order_date,
    actual_delivery_days, delivery_sla_delta_days, gross_item_value,
    total_shipping_cost, order_total_value, total_items, payment_methods
  )
  VALUES (
    S.order_id, S.customer_id, S.order_status, S.order_purchase_time, S.order_date,
    S.actual_delivery_days, S.delivery_sla_delta_days, S.gross_item_value,
    S.total_shipping_cost, S.order_total_value, S.total_items, S.payment_methods
  );