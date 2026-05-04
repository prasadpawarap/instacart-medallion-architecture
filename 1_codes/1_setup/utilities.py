# Databricks notebook source
# Utilities and constant variables for Instacart Project

bronze_schema = "bronze"
silver_schema = "silver"
gold_schema = "gold"

# COMMAND ----------
# Initialize standard widgets for paths
dbutils.widgets.text("catalog", "instacart", "Catalog")
# Set the base path to point to our newly created Unity Catalog Volume
dbutils.widgets.text("base_path", "/Volumes/instacart/default/raw_data/", "Base Path")
