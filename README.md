# End-to-End E-Commerce Data Pipeline & Executive BI (v1)
> **Looking for the v2 upgrade?** Jump straight to [v2: Live-Simulated Incremental ELT (Milestones 1A & 1B) →](#v2-upgrade)

An automated batch data engineering and analytics pipeline built on **Google Cloud Platform (BigQuery & GCS)**, **Apache Airflow**, **Docker**, and **Looker Studio** using the Brazilian Olist E-Commerce dataset (~100k orders).

---

## Architecture Overview

```text
[Olist Raw CSVs] ──► [Google Cloud Storage (GCS)]
                            │
                            ▼  (Apache Airflow on Docker - Daily @ 02:00 UTC)
             [BigQuery Staging Layer (staging.*)]
                            │
                            ▼  (Deduplication & Standardization)
          [BigQuery Silver Layer (analytics_silver.*)]
           ├── dim_customers
           ├── dim_products
           └── dim_sellers
                            │
                            ▼  (Star-Schema Fact, RFM Cohorts & ISO Geo View)
           [BigQuery Gold Layer (analytics_gold.*)]
           ├── fact_orders (Delivered-Order Grain)
           ├── agg_customer_rfm (SQL NTILE Segmentation)
           └── vw_orders_regional (ISO 3166-2 Brazil State View)
                            │
                            ▼
        [3-Page Looker Studio Executive Dashboard]
```

---

## Key Engineering Highlights

* **Keyless GCP Authentication in Docker:** Configured **Application Default Credentials (ADC)** mounted read-only into Airflow containers (`./config:/opt/airflow/config:ro`) to comply with GCP organization policies (`iam.disableServiceAccountKeyCreation`) without static service account JSON keys.
* **Self-Healing Airflow Webserver:** Added startup PID cleanup (`rm -f /opt/airflow/airflow-webserver.pid`) in `docker-compose.yaml` to prevent stale Gunicorn lock crashes across host sleep and restart cycles.
* **Medallion Warehouse Modeling:** Separated raw batch ingestion (`WRITE_TRUNCATE`), standardized Silver dimensions, delivered-order Gold facts (`fact_orders`), SQL `NTILE(4)` RFM cohorts (`agg_customer_rfm`), and a denormalized ISO-prefixed view (`BR-SP`, `BR-RJ`) for accurate Looker Studio regional mapping.

---

## Dashboard Insights (`Olist E-Commerce Executive Analytics`)

1. **Executive Sales & Revenue:** **R$ 15.42M** (`R$ 15,422,461.77`) in delivered revenue across **96,478 orders** (**R$ 159.85 AOV**, **110,197 items sold**), with credit cards driving **77.6%** of total payment volume.
2. **Logistics & Delivery SLA Operations:** **93.2%** on-time/early delivery rate (**12.5** average transit days vs. an **11.9-day** average SLA buffer) and **R$ 2.20M** total freight cost, pinpointing a March 2018 carrier transit bottleneck.
3. **Customer RFM Segmentation:** **93,358** unique customers (**R$ 165.20** average lifetime value, **237.48** avg recency days) segmented across *Champions / High Value*, *Loyal Customers*, *At-Risk*, and *Churned* cohorts.

---

## Pipeline & Dashboard Preview

### Apache Airflow Medallion DAG (`ecommerce_gcp_etl_pipeline`)
![Airflow DAG Graph](assets/airflow_dag_graph.png)

### Page 1: Executive Sales & Revenue
![Executive Sales Dashboard](assets/dashboard_page1_sales.png)

### Page 2: Logistics & Delivery SLA Operations
![Logistics & SLA Dashboard](assets/dashboard_page2_logistics.png)

### Page 3: Customer RFM Segmentation
![Customer RFM Dashboard](assets/dashboard_page3_rfm.png)

---

## Repository Structure

```text
├── assets/                          # Airflow DAG and Looker Studio screenshots
├── config/
│   └── .gitkeep                     # Mount point for local ADC credentials (ignored by Git)
├── dags/
│   └── ecommerce_gcp_pipeline.py    # Main Airflow Medallion ETL DAG
├── sql/
│   └── vw_orders_regional.sql       # BigQuery Gold view for Brazil ISO state geo-mapping
├── .gitignore                       # Blocks credentials, logs, and local runtime artifacts
├── docker-compose.yaml              # Multi-container Apache Airflow setup
└── README.md
```

---

## Local Setup & Execution

1. **Clone the repository:**
   ```bash
   git clone https://github.com/swarupchakraborty467E/ecommerce-gcp-airflow-pipeline.git
   cd ecommerce-gcp-airflow-pipeline
   ```
2. **Configure keyless GCP credentials:**
   ```bash
   gcloud auth application-default login
   ```
   Copy your generated `application_default_credentials.json` into `./config/` and set `PROJECT_ID` and `GCS_BUCKET` (`<ecommerce-analytics-lake-nov26>`) in `dags/ecommerce_gcp_pipeline.py`.
3. **Launch Airflow with Docker Compose:**
   ```bash
   docker compose up -d
   ```
   Open `http://localhost:8080` in your browser and trigger `ecommerce_gcp_etl_pipeline`.

---

---


<a id="v2-upgrade"></a>

## v2 Upgrade: Live-Simulated Incremental ELT (In Progress)

After shipping **v1** (static batch Medallion ELT), I am upgrading this pipeline one real-world engineering hurdle at a time—documenting each **Problem → Fix → Verified Result** before moving to the next milestone.

| Milestone | Status | Focus |
| :--- | :--- | :--- |
| **1A. Timeline Alignment** | ✅ Done | Shift historical Olist baseline to November 25, 2026 |
| **1B. Daily Event Producer** | ✅ Done | Synthetic daily order & state-transition generator to GCS |
| **2. Incremental Upserts** | ✅ Done | Replace `WRITE_TRUNCATE` with BigQuery `MERGE` & partitioned `fact_orders` |
| **3. Data Quality Gates** | ⏳ Planned | Automated `BigQueryCheckOperator` assertions before BI refresh |
| **4. DAG Modularization** | ⏳ Planned | Airflow `TaskGroup`s and externalized Jinja `.sql` templates |
| **5. Backfill & Live BI** | ⏳ Planned | Multi-day idempotency backfill and rolling Looker Studio windows |

---

### Milestone 1A: Historical Timeline Alignment (Static 2018 → Live 2026)

* **Code:** [`sql/migrations/01_shift_baseline_to_2026.sql`](./sql/migrations/01_shift_baseline_to_2026.sql)
* **The Hurdle:** With 2016–2018 timestamps, warehouse queries using `CURRENT_DATE()` and Looker Studio filters like *Last 7 Days* or *Last 30 Days* return zero rows. RFM recency had to rely on `MAX(order_date)` as a workaround.
* **The Fix:** Executed a one-time BigQuery SQL migration shifting all order timestamps forward by the exact day gap between the dataset's latest order and **`2026-11-25`**, creating `raw_ecommerce.stg_orders_shifted` while preserving weekday seasonality, delivery durations, and open (`approved` / `shipped` / `invoiced` / `processing`) orders.
* **Hurdles Caught & Resolved:**
  * **Compute-Storage Region Isolation:** BigQuery Studio defaulted to `US` while the project datasets reside in `asia-south1`, triggering `Not found: Dataset ... was not found in location US`. Fixed by aligning the query processing location explicitly to `asia-south1`.
  * **Dataset Naming Drift:** Corrected legacy `staging` table references to the actual `raw_ecommerce` dataset name.
* **Verified Result:**
  * Timeline: **`2024-10-13` → `2026-11-25`**
  * Total orders: **`99,441`**
  * Open orders retained for live status progression: **`2,963`**

---

### Milestone 1B: Synthetic Daily Order & State-Transition Generator

* **Code:** [`scripts/generate_daily_orders.py`](./scripts/generate_daily_orders.py) | [`docker-compose.yaml`](./docker-compose.yaml)
* **The Hurdle:** An archived Kaggle dataset has no live checkout server—and real e-commerce pipelines don't only receive new orders; they also receive **late-arriving state updates** (orders created days ago as `approved` updating to `shipped` or `delivered` today).
* **The Fix:** Built a deterministic Python event producer parameterized by execution date (`--date YYYY-MM-DD`, seeded with `random.Random(run_date_str)`) and mounted `./scripts` into the Airflow Docker containers (`${AIRFLOW_PROJ_DIR:-.}/scripts:/opt/airflow/scripts`) so it reuses existing GCP credentials and dependencies:
  * Advances up to **95 open orders** from `raw_ecommerce.stg_orders_shifted` into `shipped` (20%) or `delivered` (80%), injecting **~7% late deliveries** so SLA metrics move realistically.
  * Generates **65–110 new orders** per day sampling real product IDs, sellers, pricing, and Brazilian geographies, with **~15% returning `customer_unique_id`s** (and fresh per-order `customer_id`s matching Olist's schema) so repeat-buyer RFM cohorts evolve naturally.
  * Uploads date-partitioned CSVs directly to `gs://ecommerce-analytics-lake-nov26/daily_batches/dt=YYYY-MM-DD/`.
* **Hurdles Caught & Resolved:**
  * **GCS Bucket Validation Error:** Left placeholder angle brackets (`<ecommerce-analytics-lake-nov26>`) in `GCS_BUCKET`, causing `ValueError: Bucket names must start and end with a number or letter.` Removed the brackets to unblock uploads.
  * **Lean Container Execution:** Converted BigQuery results via `[dict(row) for row in ...result()]` into Pandas DataFrames to avoid adding extra `db-dtypes` package overhead inside the Airflow image.
* **Verified Result (Day 1 Run: `--date 2026-11-26`):**
  * `daily_batches/dt=2026-11-26/orders.csv` — **`197` rows** (`95` state updates + `102` new orders)
  * `daily_batches/dt=2026-11-26/order_items.csv` — **`117` rows**
  * `daily_batches/dt=2026-11-26/order_payments.csv` — **`102` rows**
  * `daily_batches/dt=2026-11-26/customers.csv` — **`102` rows**
---

### Milestone 2: Incremental BigQuery `MERGE` Upserts & Live RFM

* **Status:** SQL Complete (Committed locally; automated execution & validation wired in Milestone 4)
* **Code:**
  * [`sql/raw/merge_raw_daily.sql`](./sql/raw/merge_raw_daily.sql)
  * [`sql/silver/merge_dim_customers.sql`](./sql/silver/merge_dim_customers.sql)
  * [`sql/gold/merge_fact_orders.sql`](./sql/gold/merge_fact_orders.sql)
  * [`sql/gold/refresh_agg_customer_rfm.sql`](./sql/gold/refresh_agg_customer_rfm.sql)

* **The Hurdle:** Moving from a static v1 batch (`WRITE_TRUNCATE`) to daily incremental batches creates three production failure modes:
  1. **Wasted Compute & Lost State:** Full-table overwrites rescan the entire warehouse daily and wipe historical records when only ~100–200 rows changed.
  2. **Repeated Open-Order Trap:** If daily `shipped`/`delivered` updates are not merged back into `raw_ecommerce.stg_orders_shifted`, the next day's generator run picks the exact same 95 open orders again.
  3. **Missing Historical Line Items:** Late delivery updates only arrive in `orders.csv` (not `order_items.csv` or `order_payments.csv`), so base item/payment tables must accumulate new rows incrementally for downstream joins to succeed.

* **The Fix:** Audited live schemas and data types via BigQuery `INFORMATION_SCHEMA.COLUMNS` (across `raw_ecommerce`, `analytics_silver`, and `analytics_gold`) to prevent type-mismatch regressions or Looker Studio breakage, then designed a two-stage incremental `MERGE` architecture:

```text
GCS (daily_batches/dt={{ ds }}/)
   │  WRITE_TRUNCATE (~100–200 rows/day)
   ▼
raw_ecommerce.stg_*_daily          ← Disposable daily landing tables
   │  Idempotent BigQuery MERGE
   ▼
raw_ecommerce.stg_orders_shifted   ← Updated state (prevents re-picking open orders)
raw_ecommerce.stg_items / stg_payments / stg_customers
   │  Idempotent BigQuery MERGE (preserving existing 12-column Gold schema)
   ▼
analytics_silver.dim_customers  →  analytics_gold.fact_orders  →  analytics_gold.agg_customer_rfm
```

* **What Each Script Does:**
  * **`merge_raw_daily.sql`:** Upserts `stg_orders_daily` into `stg_orders_shifted` on `order_id` (updating `order_status` and preserving prior timestamps via `COALESCE`), and performs insert-only `MERGE`s on `(order_id, order_item_id)` for `stg_items`, `(order_id, payment_sequential)` for `stg_payments`, and `customer_id` for `stg_customers`.
  * **`merge_dim_customers.sql`:** Insert-only `MERGE` into `analytics_silver.dim_customers` on `customer_id`, standardizing `customer_city` (`INITCAP(TRIM(...))`) and `customer_state` (`UPPER(TRIM(...))`).
  * **`merge_fact_orders.sql`:** Upserts only orders delivered in the current daily batch into `analytics_gold.fact_orders` (one row per delivered `order_id`, matching all 12 existing columns including `actual_delivery_days`, `delivery_sla_delta_days`, `gross_item_value`, `total_shipping_cost`, `order_total_value`, `total_items`, and `payment_methods`).
  * **`refresh_agg_customer_rfm.sql`:** Rebuilds `analytics_gold.agg_customer_rfm` with `recency_days` anchored dynamically to `CURRENT_DATE()` instead of v1's static `MAX(order_date)` workaround, scoring cohorts via `NTILE(5)` into four customer segments (`Champions / High Value`, `Loyal Customers`, `At-Risk`, `Churned`).

* **Why These Queries Aren't Run Manually Yet:** All `MERGE` scripts read from the disposable `raw_ecommerce.stg_*_daily` landing tables, which Apache Airflow will populate automatically from `dt={{ ds }}` GCS batches once orchestrated in **Milestone 4**.
* **Progress Logged:** All 4 SQL scripts added and committed on `feat/v2-live-incremental` (`4e0e7e3` — `4 files changed, 182 insertions(+)`); end-to-end execution and `BigQueryCheckOperator` verification will be documented under Milestones 3 & 4.
