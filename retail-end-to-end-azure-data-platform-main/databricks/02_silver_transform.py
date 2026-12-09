# Databricks notebook source
# MAGIC %md
# MAGIC # 02 — Silver Layer: Data Cleaning, Enrichment & Star Schema Joins
# MAGIC **Retail Azure Data Analytics Project**
# MAGIC 
# MAGIC - **Purpose:** Standardize data types, deduplicate dimension records, execute multi-table joins, and calculate derived revenue metrics.
# MAGIC - **Output Format:** Optimized **Delta Lake** tables written to ADLS Gen2 Silver layer.
# MAGIC - **Security:** Credential retrieval from **Azure Key Vault** / Databricks Secret Scope.

# COMMAND ----------
# MAGIC %md
# MAGIC ### 1. Secure Parameter & Credential Configuration

# COMMAND ----------
dbutils.widgets.text("storage_account", "retailprojectsrl", "ADLS Storage Account")
dbutils.widgets.text("container_name", "retail", "ADLS Container Name")
dbutils.widgets.text("adls_key", "", "Enter ADLS Access Key (if not using Key Vault)")

storage_account_name = dbutils.widgets.get("storage_account")
container_name = dbutils.widgets.get("container_name")

# Retrieve secret securely from Azure Key Vault / Databricks Secret Scope
try:
    access_key = dbutils.secrets.get(scope="retail-scope", key="adls-storage-key")
    print("Retrieved ADLS access key securely from Key Vault.")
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
# MAGIC ### 2. Read Validated Bronze Datasets

# COMMAND ----------
df_trans_raw = spark.read.format("parquet").load(f"{base_adls_path}/bronze/transaction")
df_prod_raw  = spark.read.format("parquet").load(f"{base_adls_path}/bronze/product")
df_store_raw = spark.read.format("parquet").load(f"{base_adls_path}/bronze/store")
df_cust_raw  = spark.read.format("parquet").load(f"{base_adls_path}/bronze/customer/manish040596/azure-data-engineer---multi-source/refs/heads/main")

# COMMAND ----------
# MAGIC %md
# MAGIC ### 3. Schema Standardization & Type Casting

# COMMAND ----------
from pyspark.sql.functions import col, round

# 1. Clean Fact Table: Transactions
df_transactions_clean = df_trans_raw.select(
    col("transaction_id").cast("int"),
    col("customer_id").cast("int"),
    col("product_id").cast("int"),
    col("store_id").cast("int"),
    col("quantity").cast("int"),
    col("transaction_date").cast("date")
)

# 2. Clean Dimension: Products
df_products_clean = df_prod_raw.select(
    col("product_id").cast("int"),
    col("product_name"),
    col("category"),
    col("price").cast("double")
)

# 3. Clean Dimension: Stores
df_stores_clean = df_store_raw.select(
    col("store_id").cast("int"),
    col("store_name"),
    col("location")
)

# 4. Clean & Deduplicate Dimension: Customers
df_customers_clean = df_cust_raw.select(
    col("customer_id").cast("int"),
    col("first_name"),
    col("last_name"),
    col("email"),
    col("city"),
    col("registration_date").cast("date")
).dropDuplicates(["customer_id"])

print(f"Cleaned entities: {df_transactions_clean.count()} transactions, {df_customers_clean.count()} unique customers, {df_products_clean.count()} products, {df_stores_clean.count()} stores.")

# COMMAND ----------
# MAGIC %md
# MAGIC ### 4. Multi-Table Joins & Derived Business Metrics

# COMMAND ----------
# Star schema join: Enrich fact transactions with customer, product, and store dimensions
df_silver_unified = (
    df_transactions_clean
    .join(df_customers_clean, on="customer_id", how="inner")
    .join(df_products_clean, on="product_id", how="inner")
    .join(df_stores_clean, on="store_id", how="inner")
    .withColumn("total_amount", round(col("quantity") * col("price"), 2))
)

print(f"Unified Silver record count: {df_silver_unified.count()}")
display(df_silver_unified.limit(10))

# COMMAND ----------
# MAGIC %md
# MAGIC ### 5. Persist Silver Delta Tables to ADLS Gen2

# COMMAND ----------
# Write individual cleaned dimension and fact tables in Delta format
silver_trans_path   = f"{base_adls_path}/silver/transaction"
silver_prod_path    = f"{base_adls_path}/silver/product"
silver_store_path   = f"{base_adls_path}/silver/store"
silver_cust_path    = f"{base_adls_path}/silver/customer"
silver_unified_path = f"{base_adls_path}/silver/retail_unified"

df_transactions_clean.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(silver_trans_path)
df_products_clean.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(silver_prod_path)
df_stores_clean.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(silver_store_path)
df_customers_clean.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(silver_cust_path)

# Write unified enriched dataset
df_silver_unified.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(silver_unified_path)

print("All Silver entities successfully written to ADLS Gen2 in Delta format.")

# COMMAND ----------
# MAGIC %md
# MAGIC ### 6. Register Temporary SQL View for Validation

# COMMAND ----------
df_silver_read = spark.read.format("delta").load(silver_unified_path)
df_silver_read.createOrReplaceTempView("retail_silver_cleaned")

# COMMAND ----------
# MAGIC %sql
# MAGIC SELECT 
# MAGIC     category,
# MAGIC     COUNT(DISTINCT transaction_id) AS total_orders,
# MAGIC     SUM(quantity) AS total_units,
# MAGIC     ROUND(SUM(total_amount), 2) AS total_revenue
# MAGIC FROM retail_silver_cleaned
# MAGIC GROUP BY category
# MAGIC ORDER BY total_revenue DESC;
