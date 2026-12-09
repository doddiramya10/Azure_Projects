# Databricks notebook source
# MAGIC %md
# MAGIC # 01 — Bronze Layer: Ingestion & Data Quality Quarantine Pipeline
# MAGIC **Retail Azure Data Analytics Project**
# MAGIC 
# MAGIC - **Purpose:** Ingest raw multi-source datasets (Azure SQL transactions/products/stores & REST API customer data) from ADLS Gen2 Bronze container.
# MAGIC - **Security:** Secret-less credential retrieval using **Azure Key Vault** via Databricks Secret Scope (no hardcoded keys).
# MAGIC - **Data Governance:** Implements automated data-quality validation and routes invalid records to an audit Quarantine layer.

# COMMAND ----------
# MAGIC %md
# MAGIC ### 1. Secure Credential & Parameter Configuration
# MAGIC In production, secrets are securely retrieved from Azure Key Vault via Databricks Secret Scope.
# MAGIC Fallback to Databricks widgets is provided for interactive testing.

# COMMAND ----------
# Databricks widget parameter for interactive sessions (optional override)
dbutils.widgets.text("storage_account", "retailprojectsrl", "ADLS Storage Account")
dbutils.widgets.text("container_name", "retail", "ADLS Container Name")
dbutils.widgets.text("adls_key", "", "Enter ADLS Access Key (if not using Key Vault)")

storage_account_name = dbutils.widgets.get("storage_account")
container_name = dbutils.widgets.get("container_name")

# Retrieve secret securely from Azure Key Vault / Databricks Secret Scope
try:
    access_key = dbutils.secrets.get(scope="retail-scope", key="adls-storage-key")
    print("Successfully retrieved ADLS access key from Azure Key Vault secret scope.")
except Exception as e:
    access_key = dbutils.widgets.get("adls_key")
    if not access_key:
        raise ValueError("ADLS credential missing. Please configure 'retail-scope/adls-storage-key' in Key Vault or pass widget parameter.")
    print("Using parameter widget for ADLS authentication.")

# Configure Spark session with ADLS Gen2 storage credentials
spark.conf.set(
    f"fs.azure.account.key.{storage_account_name}.dfs.core.windows.net",
    access_key
)

# Base ADLS Path
base_adls_path = f"abfss://{container_name}@{storage_account_name}.dfs.core.windows.net"

# COMMAND ----------
# MAGIC %md
# MAGIC ### 2. Reusable ADLS Parquet Ingestion Function

# COMMAND ----------
def load_adls_parquet(relative_folder_path: str):
    """
    Reusable helper to load Parquet datasets from ADLS Gen2 Bronze landing zone.
    """
    clean_path = relative_folder_path.strip("/")
    full_path = f"{base_adls_path}/{clean_path}"
    print(f"Loading bronze dataset from: {full_path}")
    return spark.read.format("parquet").load(full_path)

# Load Bronze Raw Datasets
df_transactions_raw = load_adls_parquet("bronze/transaction")
df_products_raw     = load_adls_parquet("bronze/product")
df_stores_raw       = load_adls_parquet("bronze/store")
df_customers_raw    = load_adls_parquet("bronze/customer/manish040596/azure-data-engineer---multi-source/refs/heads/main")

print("All Bronze tables loaded successfully.")

# COMMAND ----------
# MAGIC %md
# MAGIC ### 3. Data Quality Validation & Quarantine Routing
# MAGIC **Rule Matrix:**
# MAGIC - `transaction_id`: NOT NULL and > 0
# MAGIC - `quantity`: NOT NULL and > 0
# MAGIC - `customer_id`: NOT NULL
# MAGIC - `transaction_date`: NOT NULL
# MAGIC 
# MAGIC *Enterprise Rule:* Never silently drop invalid rows. Route invalid records to `quarantine/transaction` for audit.

# COMMAND ----------
from pyspark.sql.functions import col, current_timestamp, when

# 1. Define compound validation predicate
valid_condition = (
    col("transaction_id").isNotNull() &
    (col("transaction_id") > 0) &
    col("quantity").isNotNull() &
    (col("quantity") > 0) &
    col("customer_id").isNotNull() &
    col("transaction_date").isNotNull()
)

# 2. Split dataset into Valid stream and Quarantine stream
df_valid_transactions = df_transactions_raw.filter(valid_condition)
df_quarantine = (
    df_transactions_raw.filter(~valid_condition)
    .withColumn("quarantine_timestamp", current_timestamp())
    .withColumn(
        "failure_reason",
        when(col("transaction_id").isNull(), "ERR_NULL_TXN_ID")
        .when(col("quantity") <= 0, "ERR_INVALID_QUANTITY")
        .when(col("customer_id").isNull(), "ERR_NULL_CUSTOMER_ID")
        .when(col("transaction_date").isNull(), "ERR_NULL_TXN_DATE")
        .otherwise("ERR_UNKNOWN_VALIDATION_FAILURE")
    )
)

# 3. Calculate Quality Metrics
total_bronze_cnt = df_transactions_raw.count()
valid_cnt        = df_valid_transactions.count()
quarantine_cnt   = df_quarantine.count()

print("==================================================")
print(f"Total Bronze Records Ingested : {total_bronze_cnt}")
print(f"Valid Records Passed to Silver: {valid_cnt}")
print(f"Corrupted Records Quarantined : {quarantine_cnt}")
print("==================================================")

# 4. Route quarantined records to ADLS Quarantine container (if any exist)
if quarantine_cnt > 0:
    quarantine_path = f"{base_adls_path}/quarantine/transaction"
    (
        df_quarantine.write
        .format("parquet")
        .mode("append")
        .save(quarantine_path)
    )
    print(f"Quarantined records routed to: {quarantine_path}")
else:
    print("Quality check passed: 100% clean source records ingested.")

# Display sample of validated bronze transactions
display(df_valid_transactions.limit(10))
