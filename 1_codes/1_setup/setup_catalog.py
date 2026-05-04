# Databricks notebook source
# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS instacart;

# COMMAND ----------
# MAGIC %sql
# MAGIC USE CATALOG instacart;

# COMMAND ----------
# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS instacart.default;
# MAGIC CREATE SCHEMA IF NOT EXISTS instacart.bronze;
# MAGIC CREATE SCHEMA IF NOT EXISTS instacart.silver;
# MAGIC CREATE SCHEMA IF NOT EXISTS instacart.gold;

# COMMAND ----------
# MAGIC %sql
# MAGIC -- Create a volume inside the default schema to act as our S3-like object storage
# MAGIC CREATE VOLUME IF NOT EXISTS instacart.default.raw_data;

# COMMAND ----------
# MAGIC %sql
# MAGIC SHOW DATABASES FROM instacart;
