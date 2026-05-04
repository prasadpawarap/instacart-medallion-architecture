# Databricks notebook source
# MAGIC %run ../1_setup/utilities

# COMMAND ----------
from pyspark.sql import functions as F
from delta.tables import DeltaTable

catalog = dbutils.widgets.get("catalog")
base_path = dbutils.widgets.get("base_path")

landing_path = f"{base_path}landing/"
processed_path = f"{base_path}processed/"

# COMMAND ----------
# MAGIC %md
# MAGIC ## Bronze Layer Ingestion

# COMMAND ----------
# Check if any order files exist
files = dbutils.fs.ls(landing_path)
has_orders = any("orders" in f.name for f in files)

if not has_orders:
    print("No new orders files found in landing zone. Exiting gracefully.")
    dbutils.notebook.exit("Success: No new data to process")

df_orders = (spark.read.format("csv")
          .option("header", True)
          .option("inferSchema", True)
          .load(f"{landing_path}orders*.csv")
          .withColumn("read_timestamp", F.current_timestamp())
          .select("*", "_metadata.file_name", "_metadata.file_size"))

df_orders.write.format("delta").option("delta.enableChangeDataFeed", "true").mode("append").saveAsTable(f"{catalog}.{bronze_schema}.orders_raw")

# Staging table for incremental data
df_orders.write.format("delta").option("delta.enableChangeDataFeed", "true").mode("overwrite").saveAsTable(f"{catalog}.{bronze_schema}.staging_orders")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Silver Layer Processing (UPSERTS)

# COMMAND ----------
df_staging = spark.table(f"{catalog}.{bronze_schema}.staging_orders")

# 1. Fill nulls for days_since_prior_order (first-time orders)
df_staging = df_staging.fillna({"days_since_prior_order": 0.0})

# 2. Drop any exact duplicates from staging
df_staging = df_staging.dropDuplicates(["order_id"])

# COMMAND ----------
silver_table = f"{catalog}.{silver_schema}.fact_orders"

if not (spark.catalog.tableExists(silver_table)):
    df_staging.write.format("delta").option("delta.enableChangeDataFeed", "true").mode("overwrite").saveAsTable(silver_table)
else:
    silver_delta = DeltaTable.forName(spark, silver_table)
    (silver_delta.alias("silver")
     .merge(df_staging.alias("staging"), "silver.order_id = staging.order_id")
     .whenMatchedUpdateAll()
     .whenNotMatchedInsertAll()
     .execute())

# COMMAND ----------
# MAGIC %md
# MAGIC ### Gold Layer (Aggregations)
# MAGIC Example: Daily/Hourly Order Trends

# COMMAND ----------
df_silver_orders = spark.table(f"{catalog}.{silver_schema}.fact_orders")

df_gold_hourly_trends = (df_silver_orders
                         .groupBy("order_dow", "order_hour_of_day")
                         .agg(F.count("order_id").alias("total_orders"))
                         .orderBy("order_dow", "order_hour_of_day"))

df_gold_hourly_trends.write.format("delta").option("mergeSchema", "true").mode("overwrite").saveAsTable(f"{catalog}.{gold_schema}.gold_hourly_order_trends")

# COMMAND ----------
# MAGIC %md
# MAGIC ### Move Files to Processed

# COMMAND ----------
files = dbutils.fs.ls(landing_path)
for file_info in files:
    if "orders" in file_info.name:
        dbutils.fs.mv(file_info.path, f"{processed_path}{file_info.name}", True)
