-- =============================================================================
-- Milestone 2.1: Idempotent MERGE from Daily Landing Tables into Raw Base Layer
-- =============================================================================

-- 1. Orders: Insert new checkouts + UPDATE status when open orders ship/deliver
MERGE `project-a04fb5f5-51c7-472d-baf.raw_ecommerce.stg_orders_shifted` AS T
USING `project-a04fb5f5-51c7-472d-baf.raw_ecommerce.stg_orders_daily` AS S
ON T.order_id = S.order_id
WHEN MATCHED THEN
  UPDATE SET
    order_status = S.order_status,
    order_approved_at = COALESCE(S.order_approved_at, T.order_approved_at),
    order_delivered_carrier_date = COALESCE(S.order_delivered_carrier_date, T.order_delivered_carrier_date),
    order_delivered_customer_date = COALESCE(S.order_delivered_customer_date, T.order_delivered_customer_date),
    order_estimated_delivery_date = COALESCE(S.order_estimated_delivery_date, T.order_estimated_delivery_date)
WHEN NOT MATCHED THEN
  INSERT (
    order_id, customer_id, order_status, order_purchase_timestamp,
    order_approved_at, order_delivered_carrier_date,
    order_delivered_customer_date, order_estimated_delivery_date
  )
  VALUES (
    S.order_id, S.customer_id, S.order_status, S.order_purchase_timestamp,
    S.order_approved_at, S.order_delivered_carrier_date,
    S.order_delivered_customer_date, S.order_estimated_delivery_date
  );

-- 2. Order Items: Insert-only on composite key (order_id, order_item_id)
MERGE `project-a04fb5f5-51c7-472d-baf.raw_ecommerce.stg_items` AS T
USING `project-a04fb5f5-51c7-472d-baf.raw_ecommerce.stg_items_daily` AS S
ON T.order_id = S.order_id AND T.order_item_id = S.order_item_id
WHEN NOT MATCHED THEN
  INSERT (order_id, order_item_id, product_id, seller_id, shipping_limit_date, price, freight_value)
  VALUES (S.order_id, S.order_item_id, S.product_id, S.seller_id, S.shipping_limit_date, S.price, S.freight_value);

-- 3. Order Payments: Insert-only on composite key (order_id, payment_sequential)
MERGE `project-a04fb5f5-51c7-472d-baf.raw_ecommerce.stg_payments` AS T
USING `project-a04fb5f5-51c7-472d-baf.raw_ecommerce.stg_payments_daily` AS S
ON T.order_id = S.order_id AND T.payment_sequential = S.payment_sequential
WHEN NOT MATCHED THEN
  INSERT (order_id, payment_sequential, payment_type, payment_installments, payment_value)
  VALUES (S.order_id, S.payment_sequential, S.payment_type, S.payment_installments, S.payment_value);

-- 4. Customers: Insert-only on customer_id
MERGE `project-a04fb5f5-51c7-472d-baf.raw_ecommerce.stg_customers` AS T
USING `project-a04fb5f5-51c7-472d-baf.raw_ecommerce.stg_customers_daily` AS S
ON T.customer_id = S.customer_id
WHEN NOT MATCHED THEN
  INSERT (customer_id, customer_unique_id, customer_zip_code_prefix, customer_city, customer_state)
  VALUES (S.customer_id, S.customer_unique_id, S.customer_zip_code_prefix, S.customer_city, S.customer_state);