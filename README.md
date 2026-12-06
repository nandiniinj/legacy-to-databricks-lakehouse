# Enterprise Legacy-to-Lakehouse Migration (Databricks, PySpark, Lakeflow DLT)

## 📌 Project Overview
This project demonstrates the end-to-end modernization of a legacy enterprise batch ETL pipeline (**Informatica PowerCenter + Relational SQL + Autosys**) into a cloud-native **Databricks Lakehouse** using the **Medallion Architecture (Bronze, Silver, Gold)**.

It implements both an **imperative PySpark/SQL workflow** (using Delta Lake `MERGE` and Databricks Workflows) and a **modern declarative pipeline** (using **Lakeflow Declarative Pipelines / DLT**, `AUTO CDC` for SCD Type 2, and automated Data Quality Expectations).

---

## 🏗️ Lakehouse Architecture

```mermaid
flowchart LR
    subgraph Sources["1. Landing Zone (Unity Catalog Volume)"]
        F1[("customers_*.csv")]
        F2[("orders_*.csv")]
    end

    subgraph Bronze["2. Bronze Layer (Raw Ingestion)"]
        B1["bronze_customers_raw<br/>(Auto Loader + Audit Metadata)"]
        B2["bronze_orders_raw<br/>(Auto Loader + Audit Metadata)"]
    end

    subgraph Silver["3. Silver Layer (Cleansed & SCD2)"]
        S1["silver_customers_scd2<br/>(SCD Type 2 History via MERGE / AUTO CDC)"]
        S2["silver_orders_clean<br/>(Validated Records)"]
        S3["silver_orders_quarantine<br/>(DLT Expectations / Reject Routing)"]
    end

    subgraph Gold["4. Gold Layer (Star Schema & BI)"]
        G1["dim_customer"]
        G2["fact_sales<br/>(Point-in-Time Join)"]
        G3["daily_city_sales<br/>(Materialized Aggregate)"]
    end

    F1 --> B1 --> S1 --> G1
    F2 --> B2 --> S2 --> G2
    B2 -. "Failed DQ Rules" .-> S3
    G1 --> G2 --> G3
```

---

## 🔄 Legacy-to-Modern Architecture Mapping

| Legacy Component | Databricks Lakehouse Implementation | Engineering Benefit |
| :--- | :--- | :--- |
| **Informatica Mappings & Lookups** | **PySpark & Spark SQL** | Distributed in-memory processing with schema evolution |
| **Informatica Update Strategy (SCD2)** | **Delta `MERGE INTO` & Lakeflow `AUTO CDC`** | Atomic ACID upserts with automated `__START_AT` / `__END_AT` tracking |
| **Session Reject Files (.bad)** | **DLT Expectations & Quarantine Tables** | Queryable SQL quarantine tables with automated drop/fail metrics |
| **Autosys JIL & File Watchers** | **Databricks Workflows & File Arrival Triggers** | Event-driven DAG orchestration without shell wrapper scripts |

---

## 📂 Repository Structure

```text
├── notebooks/
│   ├── 00_setup_and_data_gen.py        # Creates Unity Catalog schemas, volumes & incremental Day 1/Day 2 data
│   ├── 01_bronze_ingestion.py          # Incremental ingestion via Databricks Auto Loader (cloudFiles)
│   ├── 02_silver_transformations.py    # Imperative PySpark/SQL data quality quarantine & SCD Type 2 MERGE
│   ├── 03_gold_star_schema.sql         # Dimensional modeling (dim_customer, fact_sales) with point-in-time joins
│   └── 04_lakeflow_dlt_pipeline.sql    # End-to-end declarative ETL using Lakeflow DLT & AUTO CDC
└── README.md
```

---

## 🚀 Key Technical Highlights
* **Idempotent Incremental Ingestion:** Configured Auto Loader (`cloudFiles`) with schema inference and checkpoint tracking to process only newly arrived files.
* **Point-in-Time Historical Accuracy:** Built `fact_sales` using temporal range joins against `dim_customer` SCD Type 2 effective dates so historical transactions preserve the customer's city and loyalty tier at the time of purchase.
* **Dual Implementation:** Showcases both fine-grained programmatic control (PySpark/Delta `MERGE`) and low-maintenance declarative engineering (Lakeflow Declarative Pipelines).

---

## 🛠️ How to Reproduce (Databricks Free Edition)
1. Import the `/notebooks` directory into a Databricks workspace with Unity Catalog enabled.
2. Run `00_setup_and_data_gen.py` to initialize schemas and generate **Day 1** source files.
3. Execute notebooks `01` → `03` (or attach `04_lakeflow_dlt_pipeline.sql` to a Lakeflow ETL Pipeline).
4. Run the Day 2 cell in `00_setup_and_data_gen.py` and re-trigger the pipeline to observe SCD Type 2 row expiration and new version insertion.

