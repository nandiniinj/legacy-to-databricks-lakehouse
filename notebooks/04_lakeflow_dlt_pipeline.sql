-- Databricks notebook source
-- ==========================================
-- 1. BRONZE LAYER: Incremental Auto Loader
-- ==========================================
CREATE OR REFRESH STREAMING TABLE bronze_customers_dlt
COMMENT "Raw incremental customer records ingested via Auto Loader"
AS SELECT 
  *,
  current_timestamp() AS _ingest_timestamp,
  _metadata.file_path AS _source_file
FROM STREAM read_files(
  '/Volumes/workspace/bronze/landing_zone/customers',
  format => 'csv',
  header => true
);

CREATE OR REFRESH STREAMING TABLE bronze_orders_dlt
COMMENT "Raw incremental order records ingested via Auto Loader"
AS SELECT 
  *,
  current_timestamp() AS _ingest_timestamp,
  _metadata.file_path AS _source_file
FROM STREAM read_files(
  '/Volumes/workspace/bronze/landing_zone/orders',
  format => 'csv',
  header => true
);

-- ==========================================
-- 2. SILVER LAYER: Data Quality & SCD Type 2
-- ==========================================

-- A. Valid Orders (Drops invalid records and logs metrics in UI)
CREATE OR REFRESH STREAMING TABLE silver_orders_clean_dlt (
  CONSTRAINT valid_order_id EXPECT (order_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT positive_amount EXPECT (CAST(amount AS DOUBLE) > 0) ON VIOLATION DROP ROW
)
AS SELECT
  CAST(order_id AS INT) AS order_id,
  CAST(customer_id AS INT) AS customer_id,
  TRIM(product_name) AS product_name,
  CAST(amount AS DOUBLE) AS amount,
  CAST(order_date AS DATE) AS order_date,
  _ingest_timestamp
FROM STREAM(bronze_orders_dlt);

-- B. Quarantine Table (Captures rejected orders for audit)
CREATE OR REFRESH STREAMING TABLE silver_orders_quarantine_dlt
AS SELECT
  *,
  'Failed DLT Expectation: Amount <= 0 or Null ID' AS reject_reason
FROM STREAM(bronze_orders_dlt)
WHERE CAST(amount AS DOUBLE) <= 0 OR order_id IS NULL;

-- C. Customer SCD Type 2 using Declarative AUTO CDC (Replaces manual MERGE)
CREATE OR REFRESH STREAMING TABLE silver_customers_scd2_dlt;

CREATE FLOW customer_scd2_flow AS
AUTO CDC INTO silver_customers_scd2_dlt
FROM STREAM(bronze_customers_dlt)
KEYS (customer_id)
SEQUENCE BY CAST(updated_at AS TIMESTAMP)
COLUMNS * EXCEPT (_ingest_timestamp, _source_file)
STORED AS SCD TYPE 2;

-- ==========================================
-- 3. GOLD LAYER: Materialized Business Views
-- ==========================================
CREATE OR REFRESH MATERIALIZED VIEW gold_daily_city_sales_dlt
COMMENT "Aggregated daily revenue by city and customer loyalty tier"
AS SELECT
  o.order_date,
  c.city,
  c.loyalty_tier,
  COUNT(o.order_id) AS total_orders,
  SUM(o.amount) AS total_revenue
FROM silver_orders_clean_dlt o
JOIN silver_customers_scd2_dlt c
  ON o.customer_id = c.customer_id
 AND CAST(o.order_date AS TIMESTAMP) >= DATE_TRUNC('DAY', c.__START_AT)
 AND (c.__END_AT IS NULL OR CAST(o.order_date AS TIMESTAMP) < c.__END_AT)
GROUP BY o.order_date, c.city, c.loyalty_tier;

