# Databricks notebook source
# MAGIC %md
# MAGIC # 04 — Gold Layer: Business Aggregations & Analytical Marts
# MAGIC **Retail Azure Data Analytics Project**
# MAGIC 
# MAGIC - **Purpose:** Recompute analytical business marts from validated Silver data, avoiding aggregation drift.
# MAGIC - **Target Consumption:** Directly consumed by **Power BI** via Azure Data Lake Storage Gen2 / Databricks SQL serving layer.
# MAGIC - **Security:** Credential retrieval from **Azure Key Vault** / Databricks Secret Scope.

# COMMAND ----------
# MAGIC %md
# MAGIC ### 1. Secure Credential & Parameter Configuration

# COMMAND ----------
dbutils.widgets.text("storage_account", "retailprojectsrl", "ADLS Storage Account")
dbutils.widgets.text("container_name", "retail", "ADLS Container Name")
dbutils.widgets.text("adls_key", "", "Enter ADLS Access Key (if not using Key Vault)")

storage_account_name = dbutils.widgets.get("storage_account")
container_name = dbutils.widgets.get("container_name")

# Retrieve secret securely from Azure Key Vault / Databricks Secret Scope
try:
    access_key = dbutils.secrets.get(scope="retail-scope", key="adls-storage-key")
    print("Retrieved secret securely from Key Vault.")
except Exception as e:
    access_key = dbutils.widgets.get("adls_key")
    if not access_key:
        raise ValueError("ADLS credential missing. Configure 'retail-scope/adls-storage-key' in Key Vault.")
    print("Using widget parameter for authentication.")

spark.conf.set(
    f"fs.azure.account.key.{storage_account_name}.dfs.core.windows.net",
    access_key
)

base_adls_path = f"abfss://{container_name}@{storage_account_name}.dfs.core.windows.net"

# COMMAND ----------
# MAGIC %md
# MAGIC ### 2. Load Validated Silver Layer Tables

# COMMAND ----------
silver_trans_path   = f"{base_adls_path}/silver/transaction"
silver_prod_path    = f"{base_adls_path}/silver/product"
silver_cust_path    = f"{base_adls_path}/silver/customer"
silver_store_path   = f"{base_adls_path}/silver/store"
silver_unified_path = f"{base_adls_path}/silver/retail_unified"

df_silver_trans = spark.read.format("delta").load(silver_trans_path)
df_silver_prod  = spark.read.format("delta").load(silver_prod_path)
df_silver_cust  = spark.read.format("delta").load(silver_cust_path)
df_silver_store = spark.read.format("delta").load(silver_store_path)

print("Silver tables loaded successfully for Gold aggregation.")

# COMMAND ----------
# MAGIC %md
# MAGIC ### 3. Build Gold Analytical Marts

# COMMAND ----------
from pyspark.sql.functions import col, round, sum as _sum, count, countDistinct, avg

# Join transactions with dimensions and calculate line-item total sales amount
df_joined = (
    df_silver_trans
    .join(df_silver_prod, on="product_id", how="inner")
    .join(df_silver_cust, on="customer_id", how="inner")
    .join(df_silver_store, on="store_id", how="inner")
    .withColumn("total_sales_amount", round(col("quantity") * col("price"), 2))
)

# -------------------------------------------------------------
# Mart 1: Daily Sales Summary (Direct Power BI Time-Series Feed)
# -------------------------------------------------------------
gold_daily_sales = (
    df_joined
    .groupBy("transaction_date")
    .agg(
        round(_sum("total_sales_amount"), 2).alias("daily_revenue"),
        _sum("quantity").alias("total_units_sold"),
        count("transaction_id").alias("transaction_count")
    )
    .orderBy("transaction_date")
)

# -------------------------------------------------------------
# Mart 2: Category Performance Summary
# -------------------------------------------------------------
gold_category_summary = (
    df_joined
    .groupBy("category")
    .agg(
        round(_sum("total_sales_amount"), 2).alias("category_revenue"),
        _sum("quantity").alias("units_sold"),
        count("transaction_id").alias("order_count")
    )
    .orderBy(col("category_revenue").desc())
)

# -------------------------------------------------------------
# Mart 3: Detailed Store & Product Granular KPI Mart
# -------------------------------------------------------------
gold_store_product_mart = (
    df_joined
    .groupBy(
        "transaction_date",
        "product_id", "product_name", "category",
        "store_id", "store_name", "location"
    )
    .agg(
        _sum("quantity").alias("total_quantity_sold"),
        round(_sum("total_sales_amount"), 2).alias("total_sales_amount"),
        countDistinct("transaction_id").alias("number_of_transactions"),
        round(avg("total_sales_amount"), 2).alias("average_transaction_value")
    )
    .orderBy("transaction_date", "store_id")
)

print("All Gold analytical aggregations generated.")
display(gold_daily_sales)

# COMMAND ----------
# MAGIC %md
# MAGIC ### 4. Persist Gold Marts to ADLS Gen2 (Parquet & Delta)

# COMMAND ----------
gold_daily_path         = f"{base_adls_path}/gold_marts/daily_sales_summary"
gold_cat_path           = f"{base_adls_path}/gold_marts/category_sales_summary"
gold_store_product_path = f"{base_adls_path}/gold_marts/store_product_summary"

# Write Daily Sales Summary in Parquet & Delta formats for Power BI Direct ingestion
(
    gold_daily_sales.write.format("parquet")
    .mode("overwrite")
    .save(gold_daily_path)
)

(
    gold_category_summary.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(gold_cat_path)
)

(
    gold_store_product_mart.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(gold_store_product_path)
)

print("Gold Layer Analytical Marts successfully persisted to ADLS Gen2!")

# COMMAND ----------
# MAGIC %md
# MAGIC ### 5. Register Metastore SQL Views for Analytics & Bi-Directional Reconciliation

# COMMAND ----------
gold_daily_sales.createOrReplaceTempView("gold_daily_sales_summary")
gold_category_summary.createOrReplaceTempView("gold_category_sales_summary")
gold_store_product_mart.createOrReplaceTempView("retail_gold_sales_summary")

print("Views ready for SQL queries and reporting.")

# COMMAND ----------
# MAGIC %sql
# MAGIC -- Verification of Enterprise Baseline Reconciliations
# MAGIC SELECT 
# MAGIC     COUNT(DISTINCT transaction_date) AS active_days,
# MAGIC     SUM(daily_revenue) AS total_gross_revenue,
# MAGIC     SUM(total_units_sold) AS total_units_sold,
# MAGIC     SUM(transaction_count) AS total_transactions,
# MAGIC     ROUND(SUM(daily_revenue) / SUM(transaction_count), 2) AS enterprise_aov
# MAGIC FROM gold_daily_sales_summary;
