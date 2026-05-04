# Instacart Medallion Architecture: Interview & Project Explanation

This document explains the "Why" and "How" of every major component in your project. Use this as your study guide to prepare for data engineering interviews.

## 1. High-Level Architecture (The "Why")
We built a **Data Lakehouse** using the **Medallion Architecture**. 
- **Bronze Layer**: Raw data. We want to get the data into Delta format as fast as possible and attach audit metadata (like `read_timestamp` and `file_name`).
- **Silver Layer**: Cleansed data. We remove duplicates, handle nulls, join tables, and most importantly, perform **Upserts** (updating old records with new data).
- **Gold Layer**: Business-ready data. We aggregate the data (like grouping by hour) or flatten it (One Big Table) so Power BI can query it instantly without doing heavy math.

---

## 2. The Setup Scripts (`1_setup`)
Before processing data, we need infrastructure.

### `setup_catalog.py`
```sql
CREATE CATALOG IF NOT EXISTS instacart;
CREATE SCHEMA IF NOT EXISTS instacart.bronze;
```
**Why:** We use **Unity Catalog** to securely organize our databases. 

```sql
CREATE EXTERNAL VOLUME IF NOT EXISTS instacart.default.raw_data
```
**Why:** Volumes are Databricks' modern way to store raw files (simulating AWS S3). We upload our landing CSVs here instead of using legacy DBFS.

### `utilities.py`
```python
dbutils.widgets.text("catalog", "instacart")
catalog = dbutils.widgets.get("catalog")
```
**Why:** Instead of hardcoding the word "instacart" everywhere, we create variables (widgets). If the company wants to deploy this to a "production" database tomorrow, we only change the widget, not the code! This makes the code **environment-agnostic**.

---

## 3. Processing Dimensions (`2_dimension_data_processing`)
Dimensions are descriptive tables (Products, Aisles, Departments).

### The Try/Except Block (Idempotency)
```python
try:
    dbutils.fs.ls(f"{landing_path}{file_name}")
```
**Why:** This checks if the raw file actually exists. If a scheduled job runs and no new product file arrived, we don't want the pipeline to crash! We just catch the error and gracefully use the existing Bronze table.

### Bronze Ingestion
```python
df = (spark.read.format("csv")
      .option("header", True)
      .option("inferSchema", True)
      .option("escape", "\"")
```
**Why:** `inferSchema` automatically detects integers vs strings. `escape` is crucial for data quality because some product names have commas in them (e.g., `"Apple, Red"`), which would otherwise break the CSV reader.

```python
      .withColumn("read_timestamp", F.current_timestamp())
      .select("*", "_metadata.file_name", "_metadata.file_size"))
```
**Why:** We are injecting **Metadata**. If bad data enters the system, we can look at `_metadata.file_name` to know exactly which CSV file caused the problem.

### Silver Deduplication & Join
```python
df_products_clean = df_bronze_products.dropDuplicates(["product_id"])
```
**Why:** Basic Data Quality. We guarantee uniqueness on primary keys before joining.

```python
df_dim_products.write.format("delta").option("delta.enableChangeDataFeed", "true").mode("overwrite").saveAsTable(silver_table)
```
**Why:** 
- `mode("overwrite")`: This implements **SCD Type 1**. We drop the old dimension data and replace it with the newest catalog.
- `enableChangeDataFeed`: Even though we overwrite, Delta Lake tracks row-level changes behind the scenes. This gives us **CDC (Change Data Capture)** capabilities for free!

---

## 4. Processing Facts (`3_fact_data_processing`)
Facts are transactional data (Orders) that arrive continuously. This is where we handle incremental loads.

### Graceful Exits (The Foolproof Test)
```python
if not has_orders:
    dbutils.notebook.exit("Success: No new data to process")
```
**Why:** If the landing folder is empty, the pipeline stops here and marks the job as a Green Success. This is required for automated, hourly pipelines so they don't fail when no data arrives.

### Staging Table
```python
df_orders.write.format("delta").mode("overwrite").saveAsTable("...staging_orders")
```
**Why:** You cannot easily perform an Upsert on a Delta table using an in-memory DataFrame. You must save the new incremental data to a temporary "Staging" table first, and then merge that Staging table into the final Silver table.

### Data Cleansing (Null Handling)
```python
df_staging = df_staging.fillna({"days_since_prior_order": 0.0})
```
**Why:** First-time orders have a Null value here. Downstream math operations fail on Nulls, so we logically convert them to `0.0`.

### The Upsert (MERGE INTO)
```python
(silver_delta.alias("silver")
 .merge(df_staging.alias("staging"), "silver.order_id = staging.order_id")
 .whenMatchedUpdateAll()
 .whenNotMatchedInsertAll()
 .execute())
```
**Why:** This is the heart of Incremental Loading. 
- If `order_id` 123 already exists in Silver (`whenMatched`), we Update it with the new data.
- If `order_id` 123 is brand new (`whenNotMatched`), we Insert it. 
This guarantees **Idempotency**: we can run the exact same file 100 times, and it will never create duplicate rows!

### Moving Files to Processed
```python
dbutils.fs.mv(file_info.path, f"{processed_path}{file_info.name}", True)
```
**Why:** Once the data is safely merged into Delta, we physically move the CSV from `landing` to `processed`. This ensures the next hour's pipeline run doesn't process the same file again.

---

## 5. Dashboarding (`4_business_insights`)

```sql
CREATE OR REPLACE VIEW instacart.gold.vw_fact_orders_enriched AS ...
```
**Why:** We use the **One Big Table (OBT)** pattern. We write a SQL View that flattens the data and adds business logic (like classifying "Morning" vs "Evening" using `CASE` statements). We do this in the database so the Business Intelligence tool (Power BI/Tableau) doesn't have to do the heavy computation.

---

## 6. Orchestration (Jobs & Pipelines)
**Why:** We used Databricks Workflows to create a **DAG (Directed Acyclic Graph)**. Instead of running scripts manually, we orchestrated them visually. This ensures that `1_setup` finishes completely before `2_Process_Dimensions` or `3_Process_Orders` ever begin, guaranteeing data integrity.
