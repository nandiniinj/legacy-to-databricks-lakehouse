# Databricks notebook source
from pyspark.sql.functions import current_timestamp, col

# Create a volume to store Auto Loader state/checkpoints
spark.sql("CREATE VOLUME IF NOT EXISTS workspace.bronze.checkpoints")

def ingest_bronze(source_path, target_table, checkpoint_name):
    checkpoint_dir = f"/Volumes/workspace/bronze/checkpoints/{checkpoint_name}"
    
    # Read new CSV files incrementally using Auto Loader (cloudFiles)
    df = (spark.readStream
          .format("cloudFiles")
          .option("cloudFiles.format", "csv")
          .option("header", "true")
          .option("cloudFiles.inferColumnTypes", "true")
          .option("cloudFiles.schemaLocation", f"{checkpoint_dir}/schema")
          .load(source_path)
          # Add audit columns
          .withColumn("_ingest_timestamp", current_timestamp())
          .withColumn("_source_file", col("_metadata.file_path"))
    )
    
    # Write to Delta table in batch-streaming mode (availableNow=True)
    query = (df.writeStream
             .option("checkpointLocation", f"{checkpoint_dir}/checkpoint")
             .option("mergeSchema", "true")
             .trigger(availableNow=True)
             .toTable(target_table))
    query.awaitTermination()

ingest_bronze("/Volumes/workspace/bronze/landing_zone/customers", "workspace.bronze.customers_raw", "customers")
ingest_bronze("/Volumes/workspace/bronze/landing_zone/orders", "workspace.bronze.orders_raw", "orders")

print("Step 2 Complete: Bronze tables populated!")


# COMMAND ----------

display(spark.table("workspace.bronze.customers_raw"))