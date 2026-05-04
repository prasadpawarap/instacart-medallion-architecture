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
# MAGIC Ingest products, departments, and aisles

# COMMAND ----------
def ingest_bronze(file_name, table_name):
    try:
        # Check if new file exists in landing
        dbutils.fs.ls(f"{landing_path}{file_name}")
        
        df = (spark.read.format("csv")
              .option("header", True)
              .option("inferSchema", True)
              .option("escape", "\"")
              .load(f"{landing_path}{file_name}")
              .withColumn("read_timestamp", F.current_timestamp())
              .select("*", "_metadata.file_name", "_metadata.file_size"))
        
        df.write.format("delta").option("delta.enableChangeDataFeed", "true").option("overwriteSchema", "true").mode("overwrite").saveAsTable(f"{catalog}.{bronze_schema}.{table_name}")
    except Exception as e:
        print(f"No new {file_name} found in landing. Using existing Bronze table.")
        
    return spark.table(f"{catalog}.{bronze_schema}.{table_name}")

# COMMAND ----------
df_bronze_products = ingest_bronze("products.csv", "products")
df_bronze_departments = ingest_bronze("departments.csv", "departments")
df_bronze_aisles = ingest_bronze("aisles.csv", "aisles")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Silver Layer Processing (Joining Dimensions)

# COMMAND ----------
# Drop duplicates just in case
df_products_clean = df_bronze_products.dropDuplicates(["product_id"])
df_departments_clean = df_bronze_departments.dropDuplicates(["department_id"]).select("department_id", "department")
df_aisles_clean = df_bronze_aisles.dropDuplicates(["aisle_id"]).select("aisle_id", "aisle")

# Join them together
df_dim_products = (df_products_clean
                   .join(df_departments_clean, on="department_id", how="left")
                   .join(df_aisles_clean, on="aisle_id", how="left"))

# COMMAND ----------
# Save to Silver
silver_table = f"{catalog}.{silver_schema}.dim_products"

df_dim_products.write.format("delta").option("delta.enableChangeDataFeed", "true").option("overwriteSchema", "true").mode("overwrite").saveAsTable(silver_table)

# COMMAND ----------
# MAGIC %md
# MAGIC ### Move Files to Processed Zone

# COMMAND ----------
for file_to_move in ["products.csv", "departments.csv", "aisles.csv"]:
    try:
        dbutils.fs.mv(f"{landing_path}{file_to_move}", f"{processed_path}{file_to_move}", True)
    except Exception as e:
        pass
