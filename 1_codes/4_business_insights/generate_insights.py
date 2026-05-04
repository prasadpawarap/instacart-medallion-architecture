# Databricks notebook source
# MAGIC %run ../1_setup/utilities

# COMMAND ----------
# MAGIC %md
# MAGIC ## Business Insights & Analytics
# MAGIC In this notebook, we act as the Data Analyst. We will query our perfectly cleansed Silver and aggregated Gold tables to generate actionable business insights for Instacart.
# MAGIC 
# MAGIC *(Note: You can click the "+" button on any query result in Databricks to instantly turn it into a Bar Chart or Line Graph!)*

# COMMAND ----------
# MAGIC %md
# MAGIC ### 1. When do people order the most groceries? (Using Gold Table)

# COMMAND ----------
display(spark.sql(f"""
    SELECT 
        CASE order_dow 
            WHEN 0 THEN 'Saturday'
            WHEN 1 THEN 'Sunday'
            WHEN 2 THEN 'Monday'
            WHEN 3 THEN 'Tuesday'
            WHEN 4 THEN 'Wednesday'
            WHEN 5 THEN 'Thursday'
            WHEN 6 THEN 'Friday'
        END AS Day_of_Week,
        order_hour_of_day as Hour_of_Day,
        total_orders
    FROM {catalog}.{gold_schema}.gold_hourly_order_trends
    ORDER BY total_orders DESC
    LIMIT 15
"""))

# COMMAND ----------
# MAGIC %md
# MAGIC ### 2. Customer Retention: How long do people wait before ordering again? (Using Silver Fact Table)

# COMMAND ----------
display(spark.sql(f"""
    SELECT 
        days_since_prior_order as Days_Between_Orders,
        COUNT(order_id) as Number_of_Orders
    FROM {catalog}.{silver_schema}.fact_orders
    GROUP BY days_since_prior_order
    ORDER BY days_since_prior_order
"""))

# COMMAND ----------
# MAGIC %md
# MAGIC ### 3. Product Catalog Breakdown: Which departments have the most products available? (Using Silver Dimension Table)

# COMMAND ----------
display(spark.sql(f"""
    SELECT 
        department as Department_Name,
        COUNT(product_id) as Total_Products
    FROM {catalog}.{silver_schema}.dim_products
    GROUP BY department
    ORDER BY Total_Products DESC
    LIMIT 10
"""))
