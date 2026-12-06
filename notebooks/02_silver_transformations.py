# Databricks notebook source
# --- PART A: Data Quality & Quarantine Routing for Orders ---
spark.sql("""
CREATE OR REPLACE TABLE workspace.silver.orders_clean AS
SELECT 
    CAST(order_id AS INT) AS order_id,
    CAST(customer_id AS INT) AS customer_id,
    TRIM(product_name) AS product_name,
    CAST(amount AS DOUBLE) AS amount,
    CAST(order_date AS DATE) AS order_date,
    _ingest_timestamp
FROM workspace.bronze.orders_raw
WHERE CAST(amount AS DOUBLE) > 0 AND order_id IS NOT NULL
""")

spark.sql("""
CREATE OR REPLACE TABLE workspace.silver.orders_quarantine AS
SELECT *, 'Invalid Amount or Null ID' AS reject_reason
FROM workspace.bronze.orders_raw
WHERE CAST(amount AS DOUBLE) <= 0 OR order_id IS NULL
""")

# --- PART B: Customer SCD Type 2 ---
# 1. Initialize target SCD2 table if it doesn't exist yet
spark.sql("""
CREATE TABLE IF NOT EXISTS workspace.silver.customers_scd2 (
    customer_id INT,
    name STRING,
    email STRING,
    city STRING,
    loyalty_tier STRING,
    effective_start_date TIMESTAMP,
    effective_end_date TIMESTAMP,
    is_current BOOLEAN
) USING DELTA
""")

# 2. Deduplicate incoming Bronze records (keep latest update per customer)
spark.sql("""
CREATE OR REPLACE TEMP VIEW latest_bronze_customers AS
SELECT customer_id, name, email, city, loyalty_tier, CAST(updated_at AS TIMESTAMP) AS updated_at
FROM (
    SELECT *, ROW_NUMBER() OVER(PARTITION BY customer_id ORDER BY updated_at DESC) as rn
    FROM workspace.bronze.customers_raw
) WHERE rn = 1
""")

# 3. Execute SCD Type 2 MERGE
spark.sql("""
MERGE INTO workspace.silver.customers_scd2 AS target
USING (
    -- Branch 1: Existing active customers whose attributes changed (to expire old row)
    SELECT src.customer_id AS merge_key, src.*
    FROM latest_bronze_customers src
    JOIN workspace.silver.customers_scd2 tgt
      ON src.customer_id = tgt.customer_id AND tgt.is_current = true
    WHERE src.city <> tgt.city OR src.loyalty_tier <> tgt.loyalty_tier OR src.email <> tgt.email
    
    UNION ALL
    
    -- Branch 2: New customers OR changed customers (to insert new active row)
    SELECT NULL AS merge_key, src.*
    FROM latest_bronze_customers src
    LEFT JOIN workspace.silver.customers_scd2 tgt
      ON src.customer_id = tgt.customer_id AND tgt.is_current = true
    WHERE tgt.customer_id IS NULL 
       OR (src.city <> tgt.city OR src.loyalty_tier <> tgt.loyalty_tier OR src.email <> tgt.email)
) AS staged_updates
ON target.customer_id = staged_updates.merge_key AND target.is_current = true

WHEN MATCHED THEN
  UPDATE SET 
    target.effective_end_date = staged_updates.updated_at,
    target.is_current = false

WHEN NOT MATCHED THEN
  INSERT (customer_id, name, email, city, loyalty_tier, effective_start_date, effective_end_date, is_current)
  VALUES (staged_updates.customer_id, staged_updates.name, staged_updates.email, staged_updates.city, 
          staged_updates.loyalty_tier, staged_updates.updated_at, CAST('9999-12-31 23:59:59' AS TIMESTAMP), true)
""")

print("Step 3 Complete: Silver SCD2 and Quarantine tables updated!")
