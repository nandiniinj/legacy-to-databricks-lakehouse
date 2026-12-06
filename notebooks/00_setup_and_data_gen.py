# Databricks notebook source
# 1. Create database schemas for our 3 layers
spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.bronze")
spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.silver")
spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.gold")

# 2. Create a Managed Volume to act as our raw file landing directory
spark.sql("CREATE VOLUME IF NOT EXISTS workspace.bronze.landing_zone")

# 3. Create subfolders inside the volume
cust_landing = "/Volumes/workspace/bronze/landing_zone/customers"
orders_landing = "/Volumes/workspace/bronze/landing_zone/orders"
dbutils.fs.mkdirs(cust_landing)
dbutils.fs.mkdirs(orders_landing)

# 4. Generate Day 1 Customer CSV
day1_customers = """customer_id,name,email,city,loyalty_tier,updated_at
101,Aarav Sharma,aarav@email.com,Hyderabad,Silver,2026-12-01 08:00:00
102,Priya Nair,priya@email.com,Bengaluru,Gold,2026-12-01 08:05:00
103,Rohan Verma,rohan@email.com,Mumbai,Bronze,2026-12-01 08:10:00
"""
dbutils.fs.put(f"{cust_landing}/customers_day1.csv", day1_customers, overwrite=True)

# 5. Generate Day 1 Orders CSV (includes 1 negative amount to test error handling)
day1_orders = """order_id,customer_id,product_name,amount,order_date
5001,101,Wireless Mouse,1200.00,2026-12-01
5002,102,Mechanical Keyboard,4500.00,2026-12-01
5003,103,USB-C Hub,-500.00,2026-12-01
"""
dbutils.fs.put(f"{orders_landing}/orders_day1.csv", day1_orders, overwrite=True)
print("Step 1 Complete: Schemas, Volume, and Day 1 files created!")


# COMMAND ----------

day2_customers = """customer_id,name,email,city,loyalty_tier,updated_at
101,Aarav Sharma,aarav@email.com,Pune,Gold,2026-12-02 09:00:00
104,Sneha Reddy,sneha@email.com,Chennai,Silver,2026-12-02 09:15:00
"""
dbutils.fs.put("/Volumes/workspace/bronze/landing_zone/customers/customers_day2.csv", day2_customers, overwrite=True)

day2_orders = """order_id,customer_id,product_name,amount,order_date
5004,101,4K Monitor,18500.00,2026-12-02
5005,104,Laptop Stand,1500.00,2026-12-02
"""
dbutils.fs.put("/Volumes/workspace/bronze/landing_zone/orders/orders_day2.csv", day2_orders, overwrite=True)
