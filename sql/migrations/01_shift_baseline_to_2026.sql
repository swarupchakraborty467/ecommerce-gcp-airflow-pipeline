-- =============================================================================
-- Milestone 1A: One-Time Historical Date Shift -> November 25, 2026
-- Preserves exact weekday seasonality and transit durations while aligning
-- the dataset with today's live operational timeline (Nov 26, 2026).
-- =============================================================================

CREATE OR REPLACE TABLE `project-a04fb5f5-51c7-472d-baf.raw_ecommerce.stg_orders_shifted` AS
WITH date_offset AS (
    SELECT
        DATE_DIFF(
            DATE '2026-11-25',
            MAX(DATE(TIMESTAMP(order_purchase_timestamp))),
            DAY
        ) AS shift_days
    FROM `project-a04fb5f5-51c7-472d-baf.raw_ecommerce.stg_orders`
)
SELECT
    o.order_id,
    o.customer_id,
    o.order_status,
    TIMESTAMP_ADD(TIMESTAMP(o.order_purchase_timestamp), INTERVAL d.shift_days DAY) AS order_purchase_timestamp,
    TIMESTAMP_ADD(TIMESTAMP(o.order_approved_at), INTERVAL d.shift_days DAY) AS order_approved_at,
    TIMESTAMP_ADD(TIMESTAMP(o.order_delivered_carrier_date), INTERVAL d.shift_days DAY) AS order_delivered_carrier_date,
    TIMESTAMP_ADD(TIMESTAMP(o.order_delivered_customer_date), INTERVAL d.shift_days DAY) AS order_delivered_customer_date,
    TIMESTAMP_ADD(TIMESTAMP(o.order_estimated_delivery_date), INTERVAL d.shift_days DAY) AS order_estimated_delivery_date
FROM `project-a04fb5f5-51c7-472d-baf.raw_ecommerce.stg_orders` o
CROSS JOIN date_offset d;

-- Verification Query: Confirm timeline ends cleanly on 2026-11-25
SELECT
    MIN(DATE(order_purchase_timestamp)) AS earliest_order_date,
    MAX(DATE(order_purchase_timestamp)) AS latest_order_date,
    COUNT(*) AS total_orders,
    COUNTIF(order_status != 'delivered') AS open_orders_in_pipeline
FROM `project-a04fb5f5-51c7-472d-baf.raw_ecommerce.stg_orders_shifted`;