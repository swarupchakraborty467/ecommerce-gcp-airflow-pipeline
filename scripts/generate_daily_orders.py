import argparse
import io
import os
import random
import uuid
from datetime import datetime, timedelta

import pandas as pd
from google.cloud import bigquery, storage

# =============================================================================
# Configuration
# =============================================================================
PROJECT_ID = os.getenv("GCP_PROJECT_ID", "project-a04fb5f5-51c7-472d-baf")
GCS_BUCKET = os.getenv("GCS_BUCKET_NAME", "ecommerce-analytics-lake-nov26")
RAW_DATASET = "raw_ecommerce"
BQ_LOCATION = "asia-south1"


def query_to_df(client: bigquery.Client, sql: str) -> pd.DataFrame:
    """Execute BigQuery SQL and return a DataFrame without requiring db-dtypes."""
    rows = [dict(row) for row in client.query(sql, location=BQ_LOCATION).result()]
    return pd.DataFrame(rows)


def load_reference_pools(client: bigquery.Client):
    """Fetch valid products, sellers, and customer geographies from BigQuery."""
    items_sql = f"""
        SELECT DISTINCT
            product_id,
            seller_id,
            CAST(price AS FLOAT64) AS price,
            CAST(freight_value AS FLOAT64) AS freight_value
        FROM `{PROJECT_ID}.{RAW_DATASET}.stg_items`
        WHERE price > 0 AND freight_value >= 0
        LIMIT 5000
    """
    cust_sql = f"""
        SELECT DISTINCT
            customer_unique_id,
            customer_zip_code_prefix,
            customer_city,
            customer_state
        FROM `{PROJECT_ID}.{RAW_DATASET}.stg_customers`
        LIMIT 5000
    """
    return query_to_df(client, items_sql), query_to_df(client, cust_sql)


def fetch_open_orders_to_advance(client: bigquery.Client, run_date: datetime) -> pd.DataFrame:
    """Select a realistic slice of open orders to transition to shipped or delivered."""
    cutoff_ts = run_date.strftime("%Y-%m-%d 00:00:00")
    open_sql = f"""
        SELECT
            order_id,
            customer_id,
            order_status,
            order_purchase_timestamp,
            order_approved_at,
            order_delivered_carrier_date,
            order_estimated_delivery_date
        FROM `{PROJECT_ID}.{RAW_DATASET}.stg_orders_shifted`
        WHERE order_status IN ('approved', 'invoiced', 'processing', 'shipped')
          AND order_purchase_timestamp < TIMESTAMP('{cutoff_ts}')
        ORDER BY order_purchase_timestamp ASC
        LIMIT 95
    """
    return query_to_df(client, open_sql)


def build_daily_batch(run_date_str: str):
    run_date = datetime.strptime(run_date_str, "%Y-%m-%d")
    rng = random.Random(run_date_str)  # Deterministic output per execution date

    client = bigquery.Client(project=PROJECT_ID)
    items_df, cust_df = load_reference_pools(client)
    open_orders_df = fetch_open_orders_to_advance(client, run_date)

    orders_rows = []
    items_rows = []
    payments_rows = []
    customers_rows = []

    # -------------------------------------------------------------------------
    # Part A: Advance existing open orders (State Transitions -> shipped/delivered)
    # -------------------------------------------------------------------------
    if not open_orders_df.empty:
        for _, row in open_orders_df.iterrows():
            purchase_ts = pd.to_datetime(row["order_purchase_timestamp"]).tz_localize(None)
            approved_ts = (
                pd.to_datetime(row["order_approved_at"]).tz_localize(None)
                if pd.notnull(row["order_approved_at"])
                else purchase_ts + timedelta(hours=rng.randint(1, 12))
            )
            est_ts = (
                pd.to_datetime(row["order_estimated_delivery_date"]).tz_localize(None)
                if pd.notnull(row["order_estimated_delivery_date"])
                else purchase_ts + timedelta(days=rng.randint(14, 24))
            )

            # 80% complete delivery today; 20% move to shipped
            if rng.random() < 0.80:
                new_status = "delivered"
                carrier_ts = (
                    pd.to_datetime(row["order_delivered_carrier_date"]).tz_localize(None)
                    if pd.notnull(row["order_delivered_carrier_date"])
                    else approved_ts + timedelta(days=rng.randint(1, 3))
                )
                # Inject ~7% late deliveries to mirror real-world SLA variance
                if rng.random() < 0.07:
                    delivered_ts = est_ts + timedelta(days=rng.randint(1, 5), hours=rng.randint(1, 18))
                else:
                    delivered_ts = run_date + timedelta(hours=rng.randint(8, 21), minutes=rng.randint(0, 59))
                    if delivered_ts <= carrier_ts:
                        delivered_ts = carrier_ts + timedelta(days=1, hours=4)
            else:
                new_status = "shipped"
                carrier_ts = run_date + timedelta(hours=rng.randint(8, 19))
                delivered_ts = None

            orders_rows.append({
                "order_id": row["order_id"],
                "customer_id": row["customer_id"],
                "order_status": new_status,
                "order_purchase_timestamp": purchase_ts.strftime("%Y-%m-%d %H:%M:%S"),
                "order_approved_at": approved_ts.strftime("%Y-%m-%d %H:%M:%S"),
                "order_delivered_carrier_date": carrier_ts.strftime("%Y-%m-%d %H:%M:%S") if carrier_ts else "",
                "order_delivered_customer_date": delivered_ts.strftime("%Y-%m-%d %H:%M:%S") if delivered_ts else "",
                "order_estimated_delivery_date": est_ts.strftime("%Y-%m-%d %H:%M:%S"),
            })

    # -------------------------------------------------------------------------
    # Part B: Generate 65-110 brand-new orders for run_date
    # -------------------------------------------------------------------------
    num_new_orders = rng.randint(65, 110)
    payment_types = ["credit_card", "boleto", "voucher", "debit_card"]
    payment_weights = [0.77, 0.16, 0.05, 0.02]

    for _ in range(num_new_orders):
        order_id = uuid.uuid4().hex
        customer_id = uuid.uuid4().hex  # Olist generates a unique customer_id per order

        geo_sample = cust_df.sample(1, random_state=rng.randint(1, 1_000_000)).iloc[0]
        # 15% repeat customer_unique_id; 85% brand-new shopper
        unique_id = (
            geo_sample["customer_unique_id"]
            if rng.random() < 0.15
            else uuid.uuid4().hex
        )

        customers_rows.append({
            "customer_id": customer_id,
            "customer_unique_id": unique_id,
            "customer_zip_code_prefix": geo_sample["customer_zip_code_prefix"],
            "customer_city": geo_sample["customer_city"],
            "customer_state": geo_sample["customer_state"],
        })

        purchase_ts = run_date + timedelta(
            hours=rng.randint(0, 23),
            minutes=rng.randint(0, 59),
            seconds=rng.randint(0, 59),
        )
        approved_ts = purchase_ts + timedelta(minutes=rng.randint(10, 180))
        est_ts = purchase_ts + timedelta(days=rng.randint(12, 24))

        orders_rows.append({
            "order_id": order_id,
            "customer_id": customer_id,
            "order_status": "approved",
            "order_purchase_timestamp": purchase_ts.strftime("%Y-%m-%d %H:%M:%S"),
            "order_approved_at": approved_ts.strftime("%Y-%m-%d %H:%M:%S"),
            "order_delivered_carrier_date": "",
            "order_delivered_customer_date": "",
            "order_estimated_delivery_date": est_ts.strftime("%Y-%m-%d %H:%M:%S"),
        })

        num_items = rng.choices([1, 2, 3], weights=[0.82, 0.14, 0.04])[0]
        sampled_items = items_df.sample(num_items, random_state=rng.randint(1, 1_000_000))
        total_payment = 0.0

        for idx, (_, item) in enumerate(sampled_items.iterrows(), start=1):
            price = round(float(item["price"]), 2)
            freight = round(float(item["freight_value"]), 2)
            total_payment += price + freight

            items_rows.append({
                "order_id": order_id,
                "order_item_id": idx,
                "product_id": item["product_id"],
                "seller_id": item["seller_id"],
                "shipping_limit_date": (approved_ts + timedelta(days=4)).strftime("%Y-%m-%d %H:%M:%S"),
                "price": price,
                "freight_value": freight,
            })

        pay_type = rng.choices(payment_types, weights=payment_weights)[0]
        installments = rng.randint(1, 6) if pay_type == "credit_card" else 1

        payments_rows.append({
            "order_id": order_id,
            "payment_sequential": 1,
            "payment_type": pay_type,
            "payment_installments": installments,
            "payment_value": round(total_payment, 2),
        })

    # -------------------------------------------------------------------------
    # Part C: Upload date-partitioned CSVs to GCS
    # -------------------------------------------------------------------------
    gcs_client = storage.Client(project=PROJECT_ID)
    bucket = gcs_client.bucket(GCS_BUCKET)
    prefix = f"daily_batches/dt={run_date_str}"

    datasets = {
        "orders.csv": pd.DataFrame(orders_rows),
        "order_items.csv": pd.DataFrame(items_rows),
        "order_payments.csv": pd.DataFrame(payments_rows),
        "customers.csv": pd.DataFrame(customers_rows),
    }

    for filename, df in datasets.items():
        buf = io.StringIO()
        df.to_csv(buf, index=False)
        blob = bucket.blob(f"{prefix}/{filename}")
        blob.upload_from_string(buf.getvalue(), content_type="text/csv")
        print(f"Uploaded gs://{GCS_BUCKET}/{prefix}/{filename} ({len(df)} rows)")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Generate daily Olist e-commerce batch.")
    parser.add_argument("--date", required=True, help="Execution date in YYYY-MM-DD format")
    args = parser.parse_args()
    build_daily_batch(args.date)