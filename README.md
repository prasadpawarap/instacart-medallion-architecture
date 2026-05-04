# End-to-End Data Engineering Pipeline: Instacart Medallion Architecture

## Project Overview
This project demonstrates a production-grade Data Engineering pipeline built on **Databricks**, utilizing the **Medallion Architecture** (Bronze, Silver, Gold). The pipeline processes the Instacart dataset, simulating a real-world e-commerce data flow including incremental data loading, data quality checks, and Slowly Changing Dimensions (SCD Type 1).

## 🛠️ Tech Stack & Concepts
- **Databricks:** Compute and orchestration
- **PySpark:** Distributed data processing, joins, and aggregations
- **Delta Lake:** ACID transactions, Upserts, Change Data Feed (CDF)
- **Unity Catalog:** Modern data governance and Object Storage (Volumes)
- **Databricks Workflows:** DAG-based pipeline orchestration
- **Data Lakehouse Architecture:** Medallion pattern (Bronze -> Silver -> Gold)

## 🏗️ Architecture Flow


1. **Landing Zone (Unity Catalog Volume):** Raw CSV files are uploaded here.
2. **Bronze Layer:** Raw data is ingested as Delta tables with tracking metadata attached (file name, load timestamp).
3. **Silver Layer:** Data is cleansed (null handling, deduplication) and joined.
    - **Dimensions:** Overwrite strategy (SCD Type 1) with clean schemas.
    - **Facts:** `MERGE INTO` (Upserts) used for incremental order data.
4. **Gold Layer:** Business-level aggregations (e.g., hourly order trends) prepared for downstream BI tools.
5. **Processed Zone:** Successfully ingested files are physically moved from `landing` to `processed` to guarantee idempotency and prevent duplicate processing.

## 🚀 Key Features
- **Incremental Loading & Idempotency:** The pipeline intelligently scans the landing zone and processes only new files. It gracefully exits via `dbutils.notebook.exit()` if no new data is found.
- **Fault Tolerance:** Includes `try/except` blocks and automated file validation to prevent crashes during automated runs.
- **Data Quality:** Explicit deduplication using primary keys and `.fillna()` for handling missing historical data (e.g., first-time orders).
- **Change Data Capture (CDC):** Delta Lake's `enableChangeDataFeed` is enabled across tables to automatically track row-level Inserts, Updates, and Deletes.
