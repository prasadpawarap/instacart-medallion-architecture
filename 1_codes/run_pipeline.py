# Databricks notebook source
# MAGIC %md
# MAGIC # Master Pipeline Orchestration
# MAGIC Databricks Community Edition does not include the UI-based "Workflows" feature, so we use `dbutils.notebook.run()` to orchestrate our pipeline programmatically.

# COMMAND ----------
# Define our parameters
pipeline_params = {
    "catalog": "instacart",
    "base_path": "dbfs:/FileStore/instacart/"
}

# COMMAND ----------
# MAGIC %md
# MAGIC ### Step 1: Setup Infrastructure
# COMMAND ----------
print("Running Setup...")
dbutils.notebook.run("./1_setup/setup_catalog", 60)

# COMMAND ----------
# MAGIC %md
# MAGIC ### Step 2: Process Dimensions
# COMMAND ----------
print("Running Dimension Processing...")
dbutils.notebook.run("./2_dimension_data_processing/dim_products_processing", 120, pipeline_params)

# COMMAND ----------
# MAGIC %md
# MAGIC ### Step 3: Process Facts (Handles both Initial Load & Incremental)
# COMMAND ----------
print("Running Fact Processing...")
dbutils.notebook.run("./3_fact_data_processing/fact_orders_processing", 300, pipeline_params)

# COMMAND ----------
print("✅ Pipeline Execution Completed Successfully!")
