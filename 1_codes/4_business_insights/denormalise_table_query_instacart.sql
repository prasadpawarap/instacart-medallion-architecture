-- Databricks notebook source
-- MAGIC %md
-- MAGIC ## Create Denormalized View (One Big Table for BI)
-- MAGIC This query creates a flattened view for Business Intelligence tools (like Power BI or Tableau).
-- MAGIC We enrich the fact table with business logic so the BI tool doesn't have to do the heavy lifting.

-- COMMAND ----------
CREATE OR REPLACE VIEW instacart.gold.vw_fact_orders_enriched AS (
    SELECT 
        fo.order_id,
        fo.user_id,
        fo.order_number,
        fo.eval_set,
        
        -- Enrich Time Data (Day of Week)
        fo.order_dow,
        CASE fo.order_dow 
            WHEN 0 THEN 'Saturday'
            WHEN 1 THEN 'Sunday'
            WHEN 2 THEN 'Monday'
            WHEN 3 THEN 'Tuesday'
            WHEN 4 THEN 'Wednesday'
            WHEN 5 THEN 'Thursday'
            WHEN 6 THEN 'Friday'
        END AS day_of_week_name,
        
        -- Enrich Time Data (Time of Day Categories)
        fo.order_hour_of_day,
        CASE 
            WHEN fo.order_hour_of_day BETWEEN 5 AND 11 THEN 'Morning'
            WHEN fo.order_hour_of_day BETWEEN 12 AND 16 THEN 'Afternoon'
            WHEN fo.order_hour_of_day BETWEEN 17 AND 20 THEN 'Evening'
            ELSE 'Night'
        END AS time_of_day_category,
        
        -- Enrich Customer Retention Data
        fo.days_since_prior_order,
        CASE 
            WHEN fo.days_since_prior_order = 0.0 THEN 'First Time / Same Day Order'
            WHEN fo.days_since_prior_order BETWEEN 1.0 AND 7.0 THEN 'Weekly Customer'
            WHEN fo.days_since_prior_order BETWEEN 8.0 AND 29.0 THEN 'Monthly Customer'
            WHEN fo.days_since_prior_order >= 30.0 THEN 'Infrequent Customer'
        END AS customer_frequency_segment
        
    FROM instacart.silver.fact_orders fo
);

-- COMMAND ----------
-- Preview the flattened table
SELECT * FROM instacart.gold.vw_fact_orders_enriched LIMIT 100;
