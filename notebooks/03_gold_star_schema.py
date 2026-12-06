# Databricks notebook source
# MAGIC %sql
# MAGIC -- 1. Customer Dimension Table
# MAGIC CREATE OR REPLACE TABLE workspace.gold.dim_customer AS
# MAGIC SELECT 
# MAGIC     ROW_NUMBER() OVER (ORDER BY customer_id, effective_start_date) AS customer_sk,
# MAGIC     customer_id,
# MAGIC     name,
# MAGIC     email,
# MAGIC     city,
# MAGIC     loyalty_tier,
# MAGIC     effective_start_date,
# MAGIC     effective_end_date,
# MAGIC     is_current
# MAGIC FROM workspace.silver.customers_scd2;
# MAGIC
# MAGIC -- 2. Point-in-Time Fact Sales Table
# MAGIC CREATE OR REPLACE TABLE workspace.gold.fact_sales AS
# MAGIC SELECT 
# MAGIC     o.order_id,
# MAGIC     c.customer_sk,
# MAGIC     o.customer_id,
# MAGIC     o.product_name,
# MAGIC     o.amount,
# MAGIC     o.order_date
# MAGIC FROM workspace.silver.orders_clean o
# MAGIC LEFT JOIN workspace.gold.dim_customer c
# MAGIC   ON o.customer_id = c.customer_id
# MAGIC  AND CAST(o.order_date AS TIMESTAMP) >= DATE_TRUNC('DAY', c.effective_start_date)
# MAGIC  AND CAST(o.order_date AS TIMESTAMP) < c.effective_end_date;
# MAGIC
# MAGIC -- 3. Aggregated Business Mart
# MAGIC CREATE OR REPLACE TABLE workspace.gold.daily_city_sales AS
# MAGIC SELECT 
# MAGIC     f.order_date,
# MAGIC     c.city,
# MAGIC     c.loyalty_tier,
# MAGIC     COUNT(f.order_id) AS total_orders,
# MAGIC     SUM(f.amount) AS total_revenue
# MAGIC FROM workspace.gold.fact_sales f
# MAGIC JOIN workspace.gold.dim_customer c ON f.customer_sk = c.customer_sk
# MAGIC GROUP BY f.order_date, c.city, c.loyalty_tier;
# MAGIC
# MAGIC SELECT * FROM workspace.gold.fact_sales;
# MAGIC --SELECT * FROM workspace.gold.daily_city_sales;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM workspace.gold.daily_city_sales;